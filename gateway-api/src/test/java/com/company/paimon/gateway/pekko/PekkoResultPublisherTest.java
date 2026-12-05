package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.result.ResultPathFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.channels.SeekableByteChannel;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

class PekkoResultPublisherTest {

    @TempDir
    Path resultRoot;

    @Test
    void streamsExactBytesThroughAUniquePartAndPublishesOnlyAtEof() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        byte[] body = ("{ \"columns\": [\"名称\"], \"types\": [\"STRING\"], "
                + "\"rows\": [[\"值\"]], \"truncated\": false }").getBytes(StandardCharsets.UTF_8);
        BlockingAfterFirstReadInputStream input = new BlockingAfterFirstReadInputStream(body);
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 4_096);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<URI> publishing = executor.submit(() -> publisher.publish(job, prefix, input, () -> false));
            assertThat(input.awaitBlocked()).isTrue();

            Path directory = Path.of(URI.create(prefix));
            try (var children = Files.list(directory)) {
                assertThat(children.map(path -> path.getFileName().toString()).toList())
                        .singleElement()
                        .asString()
                        .matches("\\.data\\.json\\.[0-9a-f-]+\\.part");
            }
            assertThat(directory.resolve("data.json")).doesNotExist();

            input.release();
            URI published = publishing.get(5, TimeUnit.SECONDS);

            assertThat(published).isEqualTo(directory.resolve("data.json").toUri());
            assertThat(Files.readAllBytes(Path.of(published))).containsExactly(body);
            assertThat(sha256(Files.readAllBytes(Path.of(published)))).isEqualTo(sha256(body));
            assertNoPartFiles(directory);
        } finally {
            input.release();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void rejectsAnyPrefixOtherThanTheExactIssuedFileUri() {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 1_024);
        String issued = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());

        assertThatThrownBy(() -> publisher.publish(
                job,
                issued + "../other/",
                json("{}"),
                () -> false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("resultPrefix must exactly match the issued file URI");
        assertThat(resultRoot).isEmptyDirectory();
    }

    @Test
    void rejectsASymlinkAnywhereBelowTheResultRoot() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        Path tenant = resultRoot.resolve("queries").resolve(job.tenantId());
        Path outside = Files.createTempDirectory("pekko-publisher-outside-");
        Files.createDirectories(tenant);
        try {
            try {
                Files.createSymbolicLink(tenant.resolve(job.queryId().toString()), outside);
            } catch (UnsupportedOperationException | IOException unsupported) {
                assumeTrue(false, "symbolic links are unavailable: " + unsupported.getClass().getSimpleName());
            }
            PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 1_024);

            assertThatThrownBy(() -> publisher.publish(
                    job,
                    paths.resultPath(job.tenantId(), job.queryId(), job.attempt()),
                    json("{}"),
                    () -> false))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("resultPrefix contains a symbolic link");
            assertThat(outside).isEmptyDirectory();
        } finally {
            Files.deleteIfExists(tenant.resolve(job.queryId().toString()));
            Files.deleteIfExists(outside);
        }
    }

    @Test
    void enforcesTheMaximumWhileStreamingAndDeletesThePart() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 8);

        assertThatThrownBy(() -> publisher.publish(job, prefix, json("{\"rows\":[1]}"), () -> false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Pekko result exceeds the configured maximum");

        Path directory = Path.of(URI.create(prefix));
        assertThat(directory.resolve("data.json")).doesNotExist();
        assertNoPartFiles(directory);
    }

    @Test
    void malformedJsonNeverPublishesAndDeletesThePart() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 1_024);

        assertThatThrownBy(() -> publisher.publish(job, prefix, json("{\"rows\":["), () -> false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Pekko result response is invalid");

        Path directory = Path.of(URI.create(prefix));
        assertThat(directory.resolve("data.json")).doesNotExist();
        assertNoPartFiles(directory);
    }

    @Test
    void cancellationDeletesThePartAndNeverCreatesTheFinalFile() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        AtomicBoolean cancelled = new AtomicBoolean();
        BlockingAfterFirstReadInputStream input = new BlockingAfterFirstReadInputStream("{}".getBytes(StandardCharsets.UTF_8));
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 1_024);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<URI> publishing = executor.submit(() -> publisher.publish(job, prefix, input, cancelled::get));
            assertThat(input.awaitBlocked()).isTrue();

            cancelled.set(true);
            input.release();

            assertThatThrownBy(() -> publishing.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(PekkoResultPublisher.PublicationCancelledException.class);
            Path directory = Path.of(URI.create(prefix));
            assertThat(directory.resolve("data.json")).doesNotExist();
            assertNoPartFiles(directory);
        } finally {
            input.release();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void anExistingResultIsNeverOverwrittenAndNoPartRemains() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        Path directory = Path.of(URI.create(prefix));
        Files.createDirectories(directory);
        Path finalFile = directory.resolve("data.json");
        Files.writeString(finalFile, "{\"existing\":true}");
        PekkoResultPublisher publisher = new PekkoResultPublisher(paths, 1_024);

        assertThatThrownBy(() -> publisher.publish(job, prefix, json("{\"new\":true}"), () -> false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Pekko result already exists");

        assertThat(Files.readString(finalFile)).isEqualTo("{\"existing\":true}");
        assertNoPartFiles(directory);
    }

    @Test
    void secureDirectoryStreamStrategyPublishesWhenTheProviderSupportsIt() throws Exception {
        Files.createDirectories(resultRoot);

        try (DirectoryStream<Path> opened = Files.newDirectoryStream(resultRoot)) {
            assumeTrue(opened instanceof SecureDirectoryStream<?>,
                    "default filesystem does not expose SecureDirectoryStream");
        }

        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        URI result = new PekkoResultPublisher(
                paths, 1_024, PekkoResultPublisher.Strategy.SECURE, (point, directory) -> { }).publish(
                job,
                paths.resultPath(job.tenantId(), job.queryId(), job.attempt()),
                json("{}"),
                () -> false);

        assertThat(Files.readString(Path.of(result))).isEqualTo("{}");
    }

    @Test
    void secureStrategyFailsClosedWhenItsChannelCannotForceDurability() {
        SeekableByteChannel channel = mock(SeekableByteChannel.class);

        assertThatThrownBy(() -> PekkoResultPublisher.requireForceCapable(channel))
                .isInstanceOf(IOException.class)
                .hasMessage("Secure result channel does not support force");
    }

    @Test
    void fallbackRejectsASymlinkSwapBeforeOpeningThePart() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_DIRECTORIES_CREATED, "{}");
    }

    @Test
    void fallbackRejectsASymlinkSwapAfterOpeningTheDirectory() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_DIRECTORY_OPENED, "{}");
    }

    @Test
    void fallbackRejectsASymlinkSwapImmediatelyBeforeOpeningThePart() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.BEFORE_PART_OPEN, "{}");
    }

    @Test
    void fallbackWritesNoOutsideBytesAfterASwapImmediatelyAfterOpeningThePart() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_PART_OPEN, "{}");
    }

    @Test
    void fallbackWritesNoOutsideBytesAfterASwapBeforeAWriteChunk() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.BEFORE_WRITE_CHUNK, "{}");
    }

    @Test
    void fallbackStopsAfterASwapFollowingAWriteChunk() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_WRITE_CHUNK, "{}");
    }

    @Test
    void fallbackDoesNotPublishAfterASwapBeforeForce() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.BEFORE_FORCE, "{}");
    }

    @Test
    void fallbackDoesNotPublishAfterASwapFollowingForce() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_FORCE, "{}");
    }

    @Test
    void fallbackDoesNotMoveAfterASwapBeforeAtomicPublication() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.BEFORE_ATOMIC_MOVE, "{}");
    }

    @Test
    void fallbackNeverReturnsTheIssuedResultAfterASwapFollowingAtomicPublication() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_ATOMIC_MOVE, "{}");
    }

    @Test
    void fallbackDoesNotDeleteOutsideRootAfterASwapBeforeFailureCleanup() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.BEFORE_CLEANUP, "{\"rows\":[");
    }

    @Test
    void fallbackDoesNotDeleteOutsideRootAfterASwapFollowingFailureCleanup() throws Exception {
        assertSwapIsContained(PekkoResultPublisher.RacePoint.AFTER_CLEANUP, "{\"rows\":[");
    }

    @Test
    void discardFailsWhenCleanupIdentityCannotBeProvenAndDeletesNothingOutsideRoot() throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        Path directory = Path.of(URI.create(prefix));
        new PekkoResultPublisher(paths, 1_024).publish(job, prefix, json("{}"), () -> false);
        Path displaced = directory.resolveSibling(directory.getFileName() + ".discard-displaced");
        Path outside = Files.createTempDirectory("pekko-publisher-discard-outside-");
        Path sentinel = Files.writeString(outside.resolve("sentinel"), "keep");
        AtomicBoolean swapped = new AtomicBoolean();
        PekkoResultPublisher publisher = new PekkoResultPublisher(
                paths, 1_024, PekkoResultPublisher.Strategy.FILE_KEY_FALLBACK,
                (point, openedDirectory) -> {
            if (point == PekkoResultPublisher.RacePoint.BEFORE_CLEANUP
                    && swapped.compareAndSet(false, true)) {
                Files.move(directory, displaced);
                Files.createSymbolicLink(directory, outside);
            }
                });
        try {
            assertThatThrownBy(() -> publisher.discard(job, prefix))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Unable to discard Pekko result");
            assertThat(Files.readString(sentinel)).isEqualTo("keep");
            assertThat(outside.resolve("data.json")).doesNotExist();
            assertThat(displaced.resolve("data.json")).exists();
        } finally {
            if (Files.isSymbolicLink(directory)) {
                Files.delete(directory);
            }
            if (Files.exists(displaced)) {
                Files.move(displaced, directory);
            }
            Files.deleteIfExists(directory.resolve("data.json"));
            Files.deleteIfExists(sentinel);
            Files.deleteIfExists(outside);
        }
    }

    private void assertSwapIsContained(PekkoResultPublisher.RacePoint swapPoint, String body) throws Exception {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
        Path directory = Path.of(URI.create(prefix));
        Path displaced = directory.resolveSibling(directory.getFileName() + ".displaced-" + swapPoint.name());
        Path outside = Files.createTempDirectory("pekko-publisher-swap-outside-");
        Path sentinel = Files.writeString(outside.resolve("sentinel"), "keep");
        AtomicBoolean swapped = new AtomicBoolean();
        PekkoResultPublisher publisher = new PekkoResultPublisher(
                paths, 1_024, PekkoResultPublisher.Strategy.FILE_KEY_FALLBACK,
                (point, openedDirectory) -> {
            if (point == swapPoint && swapped.compareAndSet(false, true)) {
                assertThat(openedDirectory).isEqualTo(directory);
                Files.move(directory, displaced);
                Files.createSymbolicLink(directory, outside);
            }
                });
        try {
            assertThatThrownBy(() -> publisher.publish(job, prefix, json(body), () -> false))
                    .isInstanceOf(IllegalStateException.class);

            assertThat(swapped).isTrue();
            assertThat(Files.readString(sentinel)).isEqualTo("keep");
            try (var outsideFiles = Files.list(outside)) {
                assertThat(outsideFiles.map(path -> path.getFileName().toString()).toList())
                        .containsExactly("sentinel");
            }
            assertThat(outside.resolve("data.json")).doesNotExist();
        } finally {
            if (Files.isSymbolicLink(directory)) {
                Files.delete(directory);
            }
            if (Files.exists(displaced)) {
                Files.move(displaced, directory);
            }
            try (var outsideFiles = Files.list(outside)) {
                for (Path child : outsideFiles.toList()) {
                    Files.deleteIfExists(child);
                }
            }
            Files.deleteIfExists(outside);
        }
    }

    private static ByteArrayInputStream json(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void assertNoPartFiles(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (var children = Files.list(directory)) {
            assertThat(children.filter(path -> path.getFileName().toString().endsWith(".part"))).isEmpty();
        }
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static QueryJob job() {
        Instant now = Instant.parse("2026-08-30T00:00:00Z");
        return new QueryJob(
                UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
                0,
                QueryStatus.RUNNING,
                "PREVIEW",
                "requester-a",
                "tenant-a",
                "{}",
                "sales",
                "reporting",
                "SELECT id FROM orders",
                null,
                now,
                now,
                "CSV",
                null,
                ExecutionBackend.PEKKO);
    }

    private static final class BlockingAfterFirstReadInputStream extends InputStream {
        private final byte[] firstRead;
        private final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private boolean delivered;

        private BlockingAfterFirstReadInputStream(byte[] firstRead) {
            this.firstRead = firstRead;
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            if (!delivered) {
                delivered = true;
                int copied = Math.min(length, firstRead.length);
                System.arraycopy(firstRead, 0, target, offset, copied);
                return copied;
            }
            blocked.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("test input was not released");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("test input was interrupted", interrupted);
            }
            return -1;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int count = read(one, 0, 1);
            return count < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }

        private boolean awaitBlocked() throws InterruptedException {
            return blocked.await(5, TimeUnit.SECONDS);
        }

        private void release() {
            release.countDown();
        }
    }
}

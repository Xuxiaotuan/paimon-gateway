package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.result.PreviewResultCache;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

public final class PekkoResultPublisher {

    private static final JsonFactory JSON = new JsonFactory();
    private static final String RESULT_NAME = "data.json";
    private static final RaceHook NO_RACE = (point, directory) -> { };
    private static final Set<OpenOption> CREATE_NEW_OPTIONS = Set.of(
            StandardOpenOption.CREATE_NEW,
            StandardOpenOption.WRITE,
            LinkOption.NOFOLLOW_LINKS);

    private final ResultPathFactory resultPaths;
    private final long maxResultBytes;
    private final Strategy strategy;
    private final RaceHook raceHook;
    private final PreviewResultCache previewCache;

    public PekkoResultPublisher(ResultPathFactory resultPaths, long maxResultBytes) {
        this(resultPaths, maxResultBytes, Strategy.AUTO, NO_RACE, null);
    }

    public PekkoResultPublisher(ResultPathFactory resultPaths, long maxResultBytes, PreviewResultCache previewCache) {
        this(resultPaths, maxResultBytes, Strategy.AUTO, NO_RACE, previewCache);
    }

    PekkoResultPublisher(ResultPathFactory resultPaths, long maxResultBytes, RaceHook raceHook) {
        this(resultPaths, maxResultBytes, Strategy.AUTO, raceHook, null);
    }

    PekkoResultPublisher(
            ResultPathFactory resultPaths, long maxResultBytes, Strategy strategy, RaceHook raceHook) {
        this(resultPaths, maxResultBytes, strategy, raceHook, null);
    }

    PekkoResultPublisher(
            ResultPathFactory resultPaths,
            long maxResultBytes,
            Strategy strategy,
            RaceHook raceHook,
            PreviewResultCache previewCache) {
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        if (maxResultBytes <= 0) {
            throw new IllegalArgumentException("maxResultBytes must be positive");
        }
        this.maxResultBytes = maxResultBytes;
        this.strategy = Objects.requireNonNull(strategy, "strategy");
        this.raceHook = Objects.requireNonNull(raceHook, "raceHook");
        this.previewCache = previewCache;
    }

    public URI publish(QueryJob job, String resultPrefix, InputStream input, BooleanSupplier cancelled) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(cancelled, "cancelled");
        OpenedDirectory opened = null;
        OwnedEntry part = null;
        OwnedEntry reservation = null;
        OwnedEntry publishedEntry = null;
        boolean published = false;
        try (InputStream source = input) {
            ValidatedPrefix validated = exactPrefix(job, resultPrefix);
            createDeterministicDirectories(validated.base(), validated.directory());
            raceHook.run(RacePoint.AFTER_DIRECTORIES_CREATED, validated.directory());
            opened = openDirectory(validated.base(), validated.directory());
            raceHook.run(RacePoint.AFTER_DIRECTORY_OPENED, validated.directory());
            opened.revalidate();
            if (opened.exists(RESULT_NAME)) {
                throw new ResultAlreadyExistsException();
            }
            checkCancelled(cancelled);
            String partName = ".data.json." + UUID.randomUUID() + ".part";
            raceHook.run(RacePoint.BEFORE_PART_OPEN, validated.directory());
            opened.revalidate();
            OpenedFile partFile = opened.create(partName);
            part = partFile.entry();
            raceHook.run(RacePoint.AFTER_PART_OPEN, validated.directory());
            opened.validateOwned(part);
            streamValidatedJson(source, opened, partFile, cancelled);
            checkCancelled(cancelled);
            reservation = opened.reserve(RESULT_NAME);
            opened.validateOwned(part);
            opened.validateOwned(reservation);
            raceHook.run(RacePoint.BEFORE_ATOMIC_MOVE, validated.directory());
            opened.validateOwned(part);
            opened.validateOwned(reservation);
            publishedEntry = opened.moveOverOwnedReservation(part, reservation);
            part = null;
            reservation = null;
            opened.validateOwned(publishedEntry);
            raceHook.run(RacePoint.AFTER_ATOMIC_MOVE, validated.directory());
            checkCancelled(cancelled);
            opened.validateOwned(publishedEntry);
            published = true;
            publishedEntry = null;
            Path publishedPath = validated.directory().resolve(RESULT_NAME);
            if (previewCache != null) {
                try {
                    long size = Files.size(publishedPath);
                    if (size > 0 && size <= PreviewResultCache.MAX_ENTRY_BYTES) {
                        previewCache.put(publishedPath, Files.readAllBytes(publishedPath));
                    }
                } catch (IOException ignored) {
                    // fall back to disk on download
                }
            }
            return publishedPath.toUri();
        } catch (PublicationCancelledException failure) {
            throw failure;
        } catch (ResultTooLargeException failure) {
            throw new IllegalStateException("Pekko result exceeds the configured maximum");
        } catch (ResultAlreadyExistsException | FileAlreadyExistsException failure) {
            throw new IllegalStateException("Pekko result already exists");
        } catch (InvalidJsonException failure) {
            throw new IllegalStateException("Pekko result response is invalid");
        } catch (SecurePublicationException failure) {
            throw new IllegalStateException("Secure Pekko result publication is unavailable");
        } catch (IOException failure) {
            Throwable classified = classifiedCause(failure);
            if (classified instanceof PublicationCancelledException cancelledFailure) {
                throw cancelledFailure;
            }
            if (classified instanceof ResultTooLargeException) {
                throw new IllegalStateException("Pekko result exceeds the configured maximum");
            }
            throw new IllegalStateException("Unable to publish Pekko result");
        } finally {
            if (!published && opened != null) {
                opened.deleteIfOwned(publishedEntry);
                opened.deleteIfOwned(reservation);
                opened.deleteIfOwned(part);
            }
            close(opened);
        }
    }

    void discard(QueryJob job, String resultPrefix) {
        Objects.requireNonNull(job, "job");
        ValidatedPrefix validated = exactPrefix(job, resultPrefix);
        OpenedDirectory opened = null;
        try {
            opened = openDirectory(validated.base(), validated.directory());
            opened.revalidate();
            opened.deleteIfOwned(opened.entryIfPresent(RESULT_NAME));
            opened.revalidate();
            if (opened.entryIfPresent(RESULT_NAME) != null) {
                throw new SecurePublicationException();
            }
        } catch (NoSuchFileException missing) {
            return;
        } catch (IOException failure) {
            throw new IllegalStateException("Unable to discard Pekko result");
        } finally {
            close(opened);
        }
    }

    public static final class PublicationCancelledException extends IllegalStateException {
        public PublicationCancelledException() {
            super("Pekko result publication was cancelled");
        }
    }

    enum RacePoint {
        AFTER_DIRECTORIES_CREATED,
        AFTER_DIRECTORY_OPENED,
        BEFORE_PART_OPEN,
        AFTER_PART_OPEN,
        BEFORE_WRITE_CHUNK,
        AFTER_WRITE_CHUNK,
        BEFORE_FORCE,
        AFTER_FORCE,
        BEFORE_ATOMIC_MOVE,
        AFTER_ATOMIC_MOVE,
        BEFORE_CLEANUP,
        AFTER_CLEANUP
    }

    enum Strategy {
        AUTO,
        SECURE,
        FILE_KEY_FALLBACK
    }

    @FunctionalInterface
    interface RaceHook {
        void run(RacePoint point, Path directory) throws IOException;
    }

    private ValidatedPrefix exactPrefix(QueryJob job, String suppliedPrefix) {
        URI supplied;
        URI expected;
        try {
            supplied = URI.create(Objects.requireNonNull(suppliedPrefix, "resultPrefix"));
            expected = URI.create(resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()));
        } catch (RuntimeException invalidPrefix) {
            throw new IllegalArgumentException("resultPrefix must exactly match the issued file URI");
        }
        if (!expected.equals(supplied) || !"file".equals(expected.getScheme())) {
            throw new IllegalArgumentException("resultPrefix must exactly match the issued file URI");
        }
        Path base = Path.of(resultPaths.baseUri()).toAbsolutePath().normalize();
        Path directory = Path.of(expected).toAbsolutePath().normalize();
        if (!directory.startsWith(base) || directory.equals(base)) {
            throw new IllegalArgumentException("resultPrefix must exactly match the issued file URI");
        }
        return new ValidatedPrefix(base, directory);
    }

    private void streamValidatedJson(
            InputStream input,
            OpenedDirectory directory,
            OpenedFile part,
            BooleanSupplier cancelled) throws IOException {
        try (SeekableByteChannel channel = part.channel();
             OutputStream output = new VerifiedOutputStream(directory, part.entry(), channel);
             JsonParser parser = JSON.createParser(
                     new CopyingInputStream(input, output, maxResultBytes, cancelled))) {
            JsonToken first = parser.nextToken();
            if (first != JsonToken.START_OBJECT) {
                throw new InvalidJsonException();
            }
            parser.skipChildren();
            if (parser.nextToken() != null) {
                throw new InvalidJsonException();
            }
            output.flush();
            directory.force(part.entry(), channel);
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new InvalidJsonException();
        }
    }

    private static void createDeterministicDirectories(Path base, Path directory) throws IOException {
        Files.createDirectories(base);
        validateDirectoryComponent(base);
        Path current = base;
        for (Path component : base.relativize(directory)) {
            current = current.resolve(component);
            if (Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
                validateDirectoryComponent(current);
                continue;
            }
            try {
                Files.createDirectory(current);
            } catch (FileAlreadyExistsException raced) {
                validateDirectoryComponent(current);
            }
        }
    }

    private OpenedDirectory openDirectory(Path base, Path directory) throws IOException {
        DirectoryStream<Path> current = Files.newDirectoryStream(base);
        if (strategy != Strategy.FILE_KEY_FALLBACK && current instanceof SecureDirectoryStream<?>) {
            @SuppressWarnings("unchecked")
            SecureDirectoryStream<Path> secure = (SecureDirectoryStream<Path>) current;
            return openSecureDirectory(secure, base, directory);
        }
        current.close();
        if (strategy == Strategy.SECURE) {
            throw new SecurePublicationException();
        }
        return new FileKeyOpenedDirectory(captureDirectoryChain(base, directory));
    }

    private SecureOpenedDirectory openSecureDirectory(
            SecureDirectoryStream<Path> secure, Path base, Path directory) throws IOException {
        Path visible = base;
        try {
            requireSameDirectory(secure, visible);
            for (Path component : base.relativize(directory)) {
                SecureDirectoryStream<Path> child = secure.newDirectoryStream(component, LinkOption.NOFOLLOW_LINKS);
                visible = visible.resolve(component);
                requireSameDirectory(child, visible);
                secure.close();
                secure = child;
            }
            return new SecureOpenedDirectory(secure, directory, secureDirectoryKey(secure));
        } catch (IOException | RuntimeException failure) {
            secure.close();
            throw failure;
        }
    }

    private static List<DirectoryIdentity> captureDirectoryChain(Path base, Path directory) throws IOException {
        List<DirectoryIdentity> chain = new ArrayList<>();
        Path current = base;
        chain.add(captureDirectory(current));
        for (Path component : base.relativize(directory)) {
            current = current.resolve(component);
            DirectoryIdentity identity = captureDirectory(current);
            DirectoryIdentity parent = chain.get(chain.size() - 1);
            if (!identity.realPath().getParent().equals(parent.realPath())) {
                throw new SecurePublicationException();
            }
            chain.add(identity);
        }
        return List.copyOf(chain);
    }

    private static DirectoryIdentity captureDirectory(Path visiblePath) throws IOException {
        if (Files.isSymbolicLink(visiblePath)) {
            throw new SecurePublicationException();
        }
        BasicFileAttributes attributes = Files.readAttributes(
                visiblePath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        Object key = attributes.fileKey();
        if (!attributes.isDirectory() || key == null) {
            throw new SecurePublicationException();
        }
        Path realPath = visiblePath.toRealPath(LinkOption.NOFOLLOW_LINKS).normalize();
        return new DirectoryIdentity(visiblePath.toAbsolutePath().normalize(), realPath, key);
    }

    private static void requireSameDirectory(SecureDirectoryStream<Path> secure, Path visible) throws IOException {
        Object descriptorKey = secureDirectoryKey(secure);
        BasicFileAttributes visibleAttributes = Files.readAttributes(
                visible, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!visibleAttributes.isDirectory()
                || visibleAttributes.fileKey() == null
                || !descriptorKey.equals(visibleAttributes.fileKey())) {
            throw new SecurePublicationException();
        }
    }

    private static Object secureDirectoryKey(SecureDirectoryStream<Path> secure) throws IOException {
        BasicFileAttributeView view = secure.getFileAttributeView(BasicFileAttributeView.class);
        if (view == null) {
            throw new SecurePublicationException();
        }
        BasicFileAttributes attributes = view.readAttributes();
        if (!attributes.isDirectory() || attributes.fileKey() == null) {
            throw new SecurePublicationException();
        }
        return attributes.fileKey();
    }

    private static void validateDirectoryComponent(Path component) {
        if (Files.isSymbolicLink(component)) {
            throw new IllegalArgumentException("resultPrefix contains a symbolic link");
        }
        if (!Files.isDirectory(component, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalArgumentException("resultPrefix contains a non-directory component");
        }
    }

    private void runHook(RacePoint point, Path directory) throws IOException {
        raceHook.run(point, directory);
    }

    private static void checkCancelled(BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new PublicationCancelledException();
        }
    }

    private static Throwable classifiedCause(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof PublicationCancelledException || current instanceof ResultTooLargeException) {
                return current;
            }
            current = current.getCause();
        }
        return failure;
    }

    private static void close(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // The original publication result remains authoritative.
        }
    }

    private abstract class OpenedDirectory implements AutoCloseable {

        abstract Path visiblePath();

        abstract void revalidate() throws IOException;

        abstract OwnedEntry entryIfPresent(String name) throws IOException;

        abstract OpenedFile create(String name) throws IOException;

        abstract OwnedEntry moveOverOwnedReservation(OwnedEntry part, OwnedEntry reservation) throws IOException;

        abstract void validateOwned(OwnedEntry entry) throws IOException;

        abstract void deleteOwned(OwnedEntry entry) throws IOException;

        final boolean exists(String name) throws IOException {
            return entryIfPresent(name) != null;
        }

        final OwnedEntry reserve(String name) throws IOException {
            OpenedFile reserved = create(name);
            PekkoResultPublisher.close(reserved.channel());
            return reserved.entry();
        }

        final void write(OwnedEntry entry, SeekableByteChannel channel, byte[] bytes, int offset, int length)
                throws IOException {
            ByteBuffer buffer = ByteBuffer.wrap(bytes, offset, length);
            while (buffer.hasRemaining()) {
                validateOwned(entry);
                runHook(RacePoint.BEFORE_WRITE_CHUNK, visiblePath());
                validateOwned(entry);
                int written = channel.write(buffer);
                if (written <= 0) {
                    throw new IOException("Pekko result channel made no progress");
                }
                runHook(RacePoint.AFTER_WRITE_CHUNK, visiblePath());
                validateOwned(entry);
            }
        }

        final void force(OwnedEntry entry, SeekableByteChannel channel) throws IOException {
            validateOwned(entry);
            runHook(RacePoint.BEFORE_FORCE, visiblePath());
            validateOwned(entry);
            requireForceCapable(channel).force(true);
            runHook(RacePoint.AFTER_FORCE, visiblePath());
            validateOwned(entry);
        }

        final void deleteIfOwned(OwnedEntry entry) {
            if (entry == null) {
                return;
            }
            try {
                validateOwnedForCleanup(entry);
                runHook(RacePoint.BEFORE_CLEANUP, visiblePath());
                validateOwnedForCleanup(entry);
                deleteOwned(entry);
                runHook(RacePoint.AFTER_CLEANUP, visiblePath());
                validateAfterCleanup(entry);
            } catch (NoSuchFileException ignored) {
                // Already absent.
            } catch (IOException | RuntimeException ignored) {
                // An uncertain identity is deliberately left in place.
            }
        }

        void validateOwnedForCleanup(OwnedEntry entry) throws IOException {
            validateOwned(entry);
        }

        void validateAfterCleanup(OwnedEntry entry) throws IOException {
            revalidate();
            if (entryIfPresent(entry.name()) != null) {
                throw new SecurePublicationException();
            }
        }
    }

    private final class SecureOpenedDirectory extends OpenedDirectory {

        private final SecureDirectoryStream<Path> directory;
        private final Path visiblePath;
        private final Object directoryKey;

        private SecureOpenedDirectory(
                SecureDirectoryStream<Path> directory,
                Path visiblePath,
                Object directoryKey) {
            this.directory = directory;
            this.visiblePath = visiblePath;
            this.directoryKey = directoryKey;
        }

        @Override
        Path visiblePath() {
            return visiblePath;
        }

        @Override
        void revalidate() throws IOException {
            Object descriptorKey = secureDirectoryKey(directory);
            BasicFileAttributes visibleAttributes = Files.readAttributes(
                    visiblePath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!directoryKey.equals(descriptorKey)
                    || !visibleAttributes.isDirectory()
                    || visibleAttributes.fileKey() == null
                    || !directoryKey.equals(visibleAttributes.fileKey())) {
                throw new SecurePublicationException();
            }
        }

        @Override
        OpenedFile create(String name) throws IOException {
            Path relative = relative(name);
            SeekableByteChannel channel = directory.newByteChannel(relative, CREATE_NEW_OPTIONS);
            try {
                requireForceCapable(channel);
                return new OpenedFile(new OwnedEntry(name, entryKey(relative)), channel);
            } catch (IOException | RuntimeException failure) {
                PekkoResultPublisher.close(channel);
                try {
                    directory.deleteFile(relative);
                } catch (IOException ignored) {
                    failure.addSuppressed(ignored);
                }
                throw failure;
            }
        }

        @Override
        OwnedEntry moveOverOwnedReservation(OwnedEntry part, OwnedEntry reservation) throws IOException {
            validateOwned(part);
            validateOwned(reservation);
            directory.move(relative(part.name()), directory, relative(reservation.name()));
            OwnedEntry published = new OwnedEntry(reservation.name(), part.fileKey());
            validateOwned(published);
            if (entryIfPresent(part.name()) != null) {
                throw new SecurePublicationException();
            }
            return published;
        }

        @Override
        OwnedEntry entryIfPresent(String name) throws IOException {
            Path relative = relative(name);
            try {
                return new OwnedEntry(name, entryKey(relative));
            } catch (NoSuchFileException missing) {
                return null;
            }
        }

        private Object entryKey(Path relative) throws IOException {
            BasicFileAttributeView view = directory.getFileAttributeView(
                    relative, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
            if (view == null) {
                throw new SecurePublicationException();
            }
            BasicFileAttributes attributes = view.readAttributes();
            if (!attributes.isRegularFile() || attributes.fileKey() == null) {
                throw new SecurePublicationException();
            }
            return attributes.fileKey();
        }

        @Override
        void validateOwned(OwnedEntry entry) throws IOException {
            if (entry == null || !entry.fileKey().equals(entryKey(relative(entry.name())))) {
                throw new SecurePublicationException();
            }
        }

        @Override
        void validateOwnedForCleanup(OwnedEntry entry) throws IOException {
            if (!directoryKey.equals(secureDirectoryKey(directory))) {
                throw new SecurePublicationException();
            }
            validateOwned(entry);
        }

        @Override
        void deleteOwned(OwnedEntry entry) throws IOException {
            directory.deleteFile(relative(entry.name()));
        }

        @Override
        void validateAfterCleanup(OwnedEntry entry) throws IOException {
            if (!directoryKey.equals(secureDirectoryKey(directory)) || entryIfPresent(entry.name()) != null) {
                throw new SecurePublicationException();
            }
        }

        @Override
        public void close() throws IOException {
            directory.close();
        }
    }

    private final class FileKeyOpenedDirectory extends OpenedDirectory {

        private final List<DirectoryIdentity> chain;
        private final Path directory;

        private FileKeyOpenedDirectory(List<DirectoryIdentity> chain) throws IOException {
            this.chain = chain;
            this.directory = chain.get(chain.size() - 1).realPath();
            revalidate();
        }

        @Override
        Path visiblePath() {
            return chain.get(chain.size() - 1).visiblePath();
        }

        @Override
        void revalidate() throws IOException {
            DirectoryIdentity parent = null;
            for (DirectoryIdentity expected : chain) {
                DirectoryIdentity actual = captureDirectory(expected.visiblePath());
                if (!expected.fileKey().equals(actual.fileKey())
                        || !expected.realPath().equals(actual.realPath())
                        || (parent != null && !actual.realPath().getParent().equals(parent.realPath()))) {
                    throw new SecurePublicationException();
                }
                parent = actual;
            }
        }

        @Override
        OpenedFile create(String name) throws IOException {
            revalidate();
            Path target = target(name);
            FileChannel channel = FileChannel.open(target, CREATE_NEW_OPTIONS);
            Object openedKey = null;
            try {
                openedKey = fileKey(target);
                OwnedEntry entry = new OwnedEntry(name, openedKey);
                revalidate();
                validateOwned(entry);
                return new OpenedFile(entry, channel);
            } catch (IOException | RuntimeException failure) {
                PekkoResultPublisher.close(channel);
                deletePathIfOwned(target, openedKey);
                throw failure;
            }
        }

        @Override
        OwnedEntry moveOverOwnedReservation(OwnedEntry part, OwnedEntry reservation) throws IOException {
            validateOwned(part);
            validateOwned(reservation);
            try {
                Files.move(
                        target(part.name()),
                        target(reservation.name()),
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException unsupported) {
                throw new SecurePublicationException();
            }
            OwnedEntry published = new OwnedEntry(reservation.name(), part.fileKey());
            validateOwned(published);
            if (entryIfPresent(part.name()) != null) {
                throw new SecurePublicationException();
            }
            return published;
        }

        @Override
        OwnedEntry entryIfPresent(String name) throws IOException {
            revalidate();
            Path target = target(name);
            try {
                return new OwnedEntry(name, fileKey(target));
            } catch (NoSuchFileException missing) {
                return null;
            }
        }

        @Override
        void validateOwned(OwnedEntry entry) throws IOException {
            revalidate();
            if (entry == null || !entry.fileKey().equals(fileKey(target(entry.name())))) {
                throw new SecurePublicationException();
            }
        }

        @Override
        void deleteOwned(OwnedEntry entry) throws IOException {
            revalidate();
            Path target = target(entry.name());
            if (!entry.fileKey().equals(fileKey(target))) {
                throw new SecurePublicationException();
            }
            Files.delete(target);
            revalidate();
        }

        private void deletePathIfOwned(Path target, Object expectedKey) {
            if (expectedKey == null) {
                return;
            }
            try {
                revalidate();
                Object key = fileKey(target);
                if (expectedKey.equals(key)) {
                    Files.delete(target);
                    revalidate();
                }
            } catch (IOException | RuntimeException ignored) {
                // Leave an unprovable random entry rather than delete through a changed path.
            }
        }

        private Path target(String name) {
            return directory.resolve(relative(name));
        }

        @Override
        public void close() {
            // The fallback owns FileChannels per entry; it has no directory descriptor to close.
        }
    }

    private static Object fileKey(Path path) throws IOException {
        if (Files.isSymbolicLink(path)) {
            throw new SecurePublicationException();
        }
        BasicFileAttributes attributes = Files.readAttributes(
                path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attributes.isRegularFile() || attributes.fileKey() == null) {
            throw new SecurePublicationException();
        }
        return attributes.fileKey();
    }

    private static Path relative(String name) {
        Path relative = Path.of(name);
        if (relative.isAbsolute() || relative.getNameCount() != 1 || !relative.toString().equals(name)) {
            throw new IllegalArgumentException("result entry name is invalid");
        }
        return relative;
    }

    private final class VerifiedOutputStream extends OutputStream {

        private final OpenedDirectory directory;
        private final OwnedEntry entry;
        private final SeekableByteChannel channel;

        private VerifiedOutputStream(
                OpenedDirectory directory, OwnedEntry entry, SeekableByteChannel channel) {
            this.directory = directory;
            this.entry = entry;
            this.channel = channel;
        }

        @Override
        public void write(int value) throws IOException {
            byte[] one = {(byte) value};
            write(one, 0, 1);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            directory.write(entry, channel, bytes, offset, length);
        }
    }

    private static final class CopyingInputStream extends FilterInputStream {

        private final OutputStream output;
        private final long maximum;
        private final BooleanSupplier cancelled;
        private long copied;

        private CopyingInputStream(
                InputStream input, OutputStream output, long maximum, BooleanSupplier cancelled) {
            super(input);
            this.output = output;
            this.maximum = maximum;
            this.cancelled = cancelled;
        }

        @Override
        public int read() throws IOException {
            checkCancelled(cancelled);
            int value = super.read();
            if (value >= 0) {
                ensureCapacity(1);
                output.write(value);
                copied++;
            }
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            checkCancelled(cancelled);
            int count = super.read(bytes, offset, length);
            if (count > 0) {
                ensureCapacity(count);
                output.write(bytes, offset, count);
                copied += count;
            }
            return count;
        }

        private void ensureCapacity(int count) throws ResultTooLargeException {
            if (count > maximum - copied) {
                throw new ResultTooLargeException();
            }
        }
    }

    private record OpenedFile(OwnedEntry entry, SeekableByteChannel channel) {
    }

    static FileChannel requireForceCapable(SeekableByteChannel channel) throws IOException {
        if (channel instanceof FileChannel fileChannel) {
            return fileChannel;
        }
        throw new IOException("Secure result channel does not support force");
    }

    private record OwnedEntry(String name, Object fileKey) {
    }

    private record DirectoryIdentity(Path visiblePath, Path realPath, Object fileKey) {
    }

    private record ValidatedPrefix(Path base, Path directory) {
    }

    private static final class ResultTooLargeException extends IOException {
    }

    private static final class ResultAlreadyExistsException extends IOException {
    }

    private static final class InvalidJsonException extends IOException {
    }

    private static final class SecurePublicationException extends IOException {
    }
}

package com.company.paimon.gateway.result;

import com.company.paimon.gateway.audit.QueryAuditService;
import org.springframework.core.io.AbstractResource;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

final class AuditedDownloadResource extends AbstractResource {

    private final ResultAccessService.ValidatedDownload download;
    private final QueryAuditService audit;
    private final AtomicBoolean audited = new AtomicBoolean();

    AuditedDownloadResource(ResultAccessService.ValidatedDownload download, QueryAuditService audit) {
        this.download = Objects.requireNonNull(download, "download");
        this.audit = Objects.requireNonNull(audit, "audit");
    }

    @Override
    public String getDescription() {
        return "validated query result";
    }

    @Override
    public String getFilename() {
        return download.output().getFileName().toString();
    }

    @Override
    public long contentLength() {
        return download.size();
    }

    @Override
    public InputStream getInputStream() throws IOException {
        try {
            return new AuditedInputStream(Files.newInputStream(download.output()));
        } catch (IOException failure) {
            audit(QueryAuditService.DownloadOutcome.FAILED);
            throw failure;
        }
    }

    private void audit(QueryAuditService.DownloadOutcome outcome) {
        if (audited.compareAndSet(false, true)) {
            audit.recordDownload(download, outcome);
        }
    }

    private final class AuditedInputStream extends FilterInputStream {

        private long transferred;

        private AuditedInputStream(InputStream input) {
            super(input);
        }

        @Override
        public int read() throws IOException {
            try {
                int value = super.read();
                if (value < 0) {
                    complete();
                } else {
                    transferred++;
                }
                return value;
            } catch (IOException failure) {
                audit(QueryAuditService.DownloadOutcome.FAILED);
                throw failure;
            }
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            try {
                int read = super.read(bytes, offset, length);
                if (read < 0) {
                    complete();
                } else {
                    transferred += read;
                }
                return read;
            } catch (IOException failure) {
                audit(QueryAuditService.DownloadOutcome.FAILED);
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                if (transferred == download.size()) {
                    audit(QueryAuditService.DownloadOutcome.SUCCESS);
                } else {
                    audit(QueryAuditService.DownloadOutcome.FAILED);
                }
            }
        }

        private void complete() {
            audit(transferred == download.size()
                    ? QueryAuditService.DownloadOutcome.SUCCESS
                    : QueryAuditService.DownloadOutcome.FAILED);
        }
    }
}

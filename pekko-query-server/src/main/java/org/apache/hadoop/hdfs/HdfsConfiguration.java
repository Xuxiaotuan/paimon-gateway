package org.apache.hadoop.hdfs;

import org.apache.hadoop.conf.Configuration;

/**
 * Minimal compatibility bridge for Paimon 1.2's hard linkage to HdfsConfiguration.
 *
 * <p>The service bundles Hadoop common for local filesystem catalogs, but deliberately does not
 * bundle the Hadoop HDFS client or its DistributedFileSystem implementation.
 */
public final class HdfsConfiguration extends Configuration {
    public HdfsConfiguration() {
        super();
    }

    public HdfsConfiguration(boolean loadDefaults) {
        super(loadDefaults);
    }

    public HdfsConfiguration(Configuration other) {
        super(other);
    }

    public static void init() {
        // Paimon only requires construction; no HDFS defaults or services are registered.
    }
}

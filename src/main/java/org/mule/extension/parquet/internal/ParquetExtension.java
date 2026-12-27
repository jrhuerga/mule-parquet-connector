package org.mule.extension.parquet.internal;

import static org.mule.runtime.api.meta.Category.COMMUNITY;

import org.mule.sdk.api.annotation.JavaVersionSupport;
import org.mule.sdk.api.meta.JavaVersion;

import org.mule.runtime.extension.api.annotation.Extension;
import org.mule.runtime.extension.api.annotation.Configurations;
import org.mule.runtime.extension.api.annotation.dsl.xml.Xml;


/**
 * This is the main class of an extension, is the entry point from which configurations, connection providers, operations
 * and sources are going to be declared.
 * Originally created by Dejim Juang.
 * Maintained and forked by Jose Ramon Huerga.
 */
@Xml(prefix = "parquet")
@Extension(name = "Parquet Connector", category = COMMUNITY, vendor = "Jose Ramon Huerga")
@JavaVersionSupport({
    JavaVersion.JAVA_17
})
@Configurations(ParquetConfiguration.class)
public class ParquetExtension {

}

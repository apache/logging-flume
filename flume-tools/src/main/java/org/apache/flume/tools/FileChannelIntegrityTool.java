/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flume.tools;

import java.io.File;
import java.io.FilenameFilter;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.GnuParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.OptionBuilder;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.flume.Context;
import org.apache.flume.FlumeException;
import org.apache.flume.channel.file.CorruptEventException;
import org.apache.flume.channel.file.EventUtils;
import org.apache.flume.channel.file.FileChannel;
import org.apache.flume.channel.file.FileChannelConfiguration;
import org.apache.flume.channel.file.Log;
import org.apache.flume.channel.file.LogFile;
import org.apache.flume.channel.file.LogFileV3;
import org.apache.flume.channel.file.LogRecord;
import org.apache.flume.channel.file.Serialization;
import org.apache.flume.channel.file.TransactionEventRecord;
import org.apache.flume.conf.BasicConfigurationConstants;
import org.apache.flume.conf.ConfigurationNotFoundException;
import org.apache.flume.conf.FlumeConfiguration;
import org.apache.flume.event.Event;
import org.apache.flume.node.ConfigurationSource;
import org.apache.flume.node.ConfigurationSourceFactory;
import org.apache.flume.node.UriConfigurationProvider;
import org.apache.flume.node.net.AuthorizationProvider;
import org.apache.flume.node.net.BasicAuthorizationProvider;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class FileChannelIntegrityTool implements FlumeTool {
    private static final Logger logger = LogManager.getLogger();

    private final List<File> dataDirs = new ArrayList<File>();

    private EventValidator eventValidator = EventValidator.NOOP_VALIDATOR;

    private long totalPutEvents;
    private long invalidEvents;
    private long eventsWithException;
    private long corruptEvents;
    private long validEvents;
    private long totalChannelEvents;

    @Override
    public void run(String[] args) throws IOException, ParseException {
        boolean shouldContinue = parseCommandLineOpts(args);
        if (!shouldContinue) {
            logger.error("Could not parse command line options. Exiting ...");
            System.exit(1);
        }
        for (File dataDir : dataDirs) {
            File[] dataFiles = dataDir.listFiles(new FilenameFilter() {
                @Override
                public boolean accept(File dir, String name) {
                    if (!name.endsWith(Serialization.METADATA_FILENAME)
                            && !name.endsWith(Serialization.METADATA_TMP_FILENAME)
                            && !name.endsWith(Serialization.OLD_METADATA_FILENAME)
                            && !name.equals(Log.FILE_LOCK)) {
                        return true;
                    }
                    return false;
                }
            });
            if (dataFiles != null && dataFiles.length > 0) {
                for (File dataFile : dataFiles) {
                    logger.info("Checking for corruption in " + dataFile.toString());
                    LogFile.SequentialReader reader = new LogFileV3.SequentialReader(dataFile, null, true);
                    LogFile.OperationRecordUpdater updater = new LogFile.OperationRecordUpdater(dataFile);
                    boolean fileDone = false;
                    boolean fileBackedup = false;
                    while (!fileDone) {
                        long eventPosition = 0;
                        try {
                            // This depends on the fact that events are of the form:
                            // Type, length, data.
                            eventPosition = reader.getPosition();
                            // Try to get the record, if the checksums don't match,
                            // this will throw a CorruptEventException - so the real logic
                            // is in the catch block below.
                            LogRecord record = reader.next();
                            totalChannelEvents++;
                            if (record != null) {
                                TransactionEventRecord recordEvent = record.getEvent();
                                Event event = EventUtils.getEventFromTransactionEvent(recordEvent);
                                if (event != null) {
                                    totalPutEvents++;
                                    try {
                                        if (!eventValidator.validateEvent(event)) {
                                            if (!fileBackedup) {
                                                Serialization.copyFile(
                                                        dataFile,
                                                        new File(dataFile.getParent(), dataFile.getName() + ".bak"));
                                                fileBackedup = true;
                                            }
                                            invalidEvents++;
                                            updater.markRecordAsNoop(eventPosition);
                                        } else {
                                            validEvents++;
                                        }
                                    } catch (Exception e) {
                                        // OOPS, didn't expected an exception
                                        // considering as failure case
                                        // marking as noop
                                        System.err.println("Encountered Exception while validating event, "
                                                + "marking as invalid");
                                        updater.markRecordAsNoop(eventPosition);
                                        eventsWithException++;
                                    }
                                }
                            } else {
                                fileDone = true;
                            }
                        } catch (CorruptEventException e) {
                            corruptEvents++;
                            totalChannelEvents++;
                            logger.warn("Corruption found in " + dataFile.toString() + " at " + eventPosition);
                            if (!fileBackedup) {
                                Serialization.copyFile(
                                        dataFile, new File(dataFile.getParent(), dataFile.getName() + ".bak"));
                                fileBackedup = true;
                            }
                            updater.markRecordAsNoop(eventPosition);
                        }
                    }
                    updater.close();
                    reader.close();
                }
            }
        }
        printSummary();
    }

    private boolean parseCommandLineOpts(String[] args) throws ParseException {
        Options options = new Options();
        options.addOption(
                        "l",
                        "dataDirs",
                        true,
                        "Comma-separated list of data "
                                + "directories which the tool must verify. This option is mandatory")
                .addOption("h", "help", false, "Display help")
                .addOption("e", "eventValidator", true, "Fully Qualified Name of Event Validator Implementation")
                .addOption(
                        "u",
                        "conf-uri",
                        true,
                        "Agent configuration URI. The data directories of the agent's file channels are verified. "
                                + "May be repeated. Required if dataDirs is missing")
                .addOption("n", "name", true, "The name of the agent. Required with conf-uri")
                .addOption("a", "auth-provider", true, "Authorization provider class used to access conf-uri")
                .addOption("user", "conf-user", true, "User name to access conf-uri")
                .addOption("pwd", "conf-password", true, "Password to access conf-uri");

        Option property = OptionBuilder.withArgName("property=value")
                .hasArgs(2)
                .withValueSeparator()
                .withDescription("custom properties")
                .create("D");

        options.addOption(property);

        CommandLineParser parser = new GnuParser();
        CommandLine commandLine = parser.parse(options, args);
        if (commandLine.hasOption("help")) {
            new HelpFormatter().printHelp("bin/flume-ng tool fcintegritytool ", options, true);
            return false;
        }
        if (!commandLine.hasOption("dataDirs") && !commandLine.hasOption("conf-uri")) {
            new HelpFormatter()
                    .printHelp(
                            "bin/flume-ng tool fcintegritytool ",
                            "",
                            options,
                            "Either dataDirs or conf-uri is required.",
                            true);
            return false;
        }
        if (commandLine.hasOption("dataDirs")) {
            addDataDirs(commandLine.getOptionValue("dataDirs"));
        }
        if (commandLine.hasOption("conf-uri")) {
            String agentName = commandLine.getOptionValue("name");
            if (agentName == null || agentName.isEmpty()) {
                new HelpFormatter()
                        .printHelp(
                                "bin/flume-ng tool fcintegritytool ",
                                "",
                                options,
                                "name is required with conf-uri.",
                                true);
                return false;
            }
            AuthorizationProvider authorizationProvider = createAuthorizationProvider(commandLine, args);
            if (authorizationProvider == null && commandLine.hasOption("auth-provider")) {
                return false;
            }
            if (!addDataDirsFromConfiguration(
                    commandLine.getOptionValues("conf-uri"), agentName, authorizationProvider)) {
                return false;
            }
        }

        if (commandLine.hasOption("eventValidator")) {
            try {
                Class<? extends EventValidator.Builder> eventValidatorClassName =
                        (Class<? extends EventValidator.Builder>)
                                Class.forName(commandLine.getOptionValue("eventValidator"));
                EventValidator.Builder eventValidatorBuilder = eventValidatorClassName.newInstance();

                // Pass on the configuration parameter
                Properties systemProperties = commandLine.getOptionProperties("D");
                Context context = new Context();

                Set<String> keys = systemProperties.stringPropertyNames();
                for (String key : keys) {
                    context.put(key, systemProperties.getProperty(key));
                }
                eventValidatorBuilder.configure(context);
                eventValidator = eventValidatorBuilder.build();
            } catch (Exception e) {
                System.err.println(String.format(
                        "Could find class %s in lib folder", commandLine.getOptionValue("eventValidator")));
                e.printStackTrace();
                return false;
            }
        }
        return true;
    }

    private void addDataDirs(String commaSeparatedDirs) {
        for (String dataDir : commaSeparatedDirs.split(",")) {
            dataDir = dataDir.trim();
            if (dataDir.isEmpty()) {
                continue;
            }
            File f = new File(dataDir);
            if (!f.exists()) {
                throw new FlumeException("Data directory, " + dataDir + " does not exist.");
            }
            if (!dataDirs.contains(f)) {
                dataDirs.add(f);
            }
        }
    }

    private AuthorizationProvider createAuthorizationProvider(CommandLine commandLine, String[] args) {
        String authProviderClass = commandLine.getOptionValue("auth-provider");
        if (authProviderClass != null) {
            try {
                Class<?> clazz = Class.forName(authProviderClass);
                Object obj = clazz.getDeclaredConstructor(String[].class).newInstance((Object[]) args);
                if (obj instanceof AuthorizationProvider) {
                    return (AuthorizationProvider) obj;
                }
                logger.error("The supplied authorization provider does not implement AuthorizationProvider");
            } catch (ReflectiveOperationException ex) {
                logger.error("Unable to create authorization provider: {}", ex.getMessage());
            }
            return null;
        }
        String confUser = commandLine.getOptionValue("conf-user");
        String confPassword = commandLine.getOptionValue("conf-password");
        if (confUser != null && !confUser.isEmpty() && confPassword != null && !confPassword.isEmpty()) {
            return new BasicAuthorizationProvider(confUser, confPassword);
        }
        return null;
    }

    /**
     * Loads the agent configuration from the given URIs and adds the data directories of every
     * file channel configured for the agent.
     */
    private boolean addDataDirsFromConfiguration(
            String[] uris, String agentName, AuthorizationProvider authorizationProvider) {
        List<ConfigurationSource> configurationSources = new ArrayList<>();
        for (String uri : uris) {
            try {
                ConfigurationSource source =
                        ConfigurationSourceFactory.getConfigurationSource(toUri(uri), authorizationProvider, true);
                if (source == null) {
                    logger.error("Unsupported configuration URI: {}", uri);
                    return false;
                }
                configurationSources.add(source);
            } catch (ConfigurationNotFoundException ex) {
                if (!ex.isOptional()) {
                    logger.error("Configuration {} was not found", uri);
                    return false;
                }
            } catch (URISyntaxException ex) {
                logger.error("Invalid configuration URI {}: {}", uri, ex.getMessage());
                return false;
            }
        }
        FlumeConfiguration flumeConfiguration =
                new UriConfigurationProvider(agentName, configurationSources, null, null, 0).getFlumeConfiguration();
        FlumeConfiguration.AgentConfiguration agentConf = flumeConfiguration.getConfigurationFor(agentName);
        if (agentConf == null) {
            logger.error("No configuration found for agent {}", agentName);
            return false;
        }
        int fileChannels = 0;
        for (Map.Entry<String, Context> entry : agentConf.getChannelContext().entrySet()) {
            Context context = entry.getValue();
            if (!isFileChannel(context.getString(BasicConfigurationConstants.CONFIG_TYPE))) {
                continue;
            }
            fileChannels++;
            String channelDataDirs = context.getString(
                    FileChannelConfiguration.DATA_DIRS, System.getProperty("user.home") + "/.flume/file-channel/data");
            logger.info("Checking file channel {} with data directories {}", entry.getKey(), channelDataDirs);
            addDataDirs(channelDataDirs);
        }
        if (fileChannels == 0) {
            logger.error("Agent {} has no file channels configured", agentName);
            return false;
        }
        return true;
    }

    /**
     * Converts the argument to a URI. A value without a scheme is treated as a file path.
     */
    private static URI toUri(String value) throws URISyntaxException {
        String optionalPrefix = "";
        String location = value;
        if (location.startsWith(ConfigurationSourceFactory.OPTIONAL)) {
            optionalPrefix = ConfigurationSourceFactory.OPTIONAL;
            location = location.substring(optionalPrefix.length());
        }
        URI uri;
        try {
            uri = new URI(location);
        } catch (URISyntaxException ex) {
            uri = null;
        }
        if (uri == null || uri.getScheme() == null || uri.getScheme().length() == 1) {
            // No scheme (or a Windows drive letter): treat it as a file path.
            uri = new File(location).getAbsoluteFile().toURI();
        }
        return new URI(optionalPrefix + uri);
    }

    private static boolean isFileChannel(String type) {
        return type != null
                && ("file".equals(type.toLowerCase(Locale.ROOT))
                        || FileChannel.class.getName().equals(type));
    }

    /**
     * Prints the summary of run. Following information is printed
     *
     */
    private void printSummary() {
        System.out.println("---------- Summary --------------------");
        System.out.println("Number of Events in the Channel = " + totalChannelEvents++);
        System.out.println("Number of Put Events Processed = " + totalPutEvents);
        System.out.println("Number of Valid Put Events = " + validEvents);
        System.out.println("Number of Invalid Put Events = " + invalidEvents);
        System.out.println("Number of Put Events that threw Exception during validation = " + eventsWithException);
        System.out.println("Number of Corrupt Events = " + corruptEvents);
        System.out.println("---------------------------------------");
    }
}

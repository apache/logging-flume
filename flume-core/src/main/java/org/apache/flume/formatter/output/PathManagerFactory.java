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
package org.apache.flume.formatter.output;

import aQute.bnd.annotation.Cardinality;
import aQute.bnd.annotation.Resolution;
import aQute.bnd.annotation.spi.ServiceConsumer;
import com.google.common.base.Preconditions;
import org.apache.flume.Context;
import org.apache.flume.spi.PathManagerProvider;
import org.apache.flume.spi.internal.ComponentRegistry;

/**
 * Create PathManager instances.
 */
@ServiceConsumer(
        value = PathManagerProvider.class,
        resolution = Resolution.OPTIONAL,
        cardinality = Cardinality.MULTIPLE)
public class PathManagerFactory {

    private static final ComponentRegistry<PathManagerProvider, PathManager.Builder> REGISTRY = ComponentRegistry.of(
            PathManagerProvider.class, PathManagerProvider::of, PathManager.Builder.class, "path manager");

    public static PathManager getInstance(String managerType, Context context) {
        Preconditions.checkNotNull(managerType, "path manager type must not be null");
        return REGISTRY.create(managerType).build(context);
    }
}

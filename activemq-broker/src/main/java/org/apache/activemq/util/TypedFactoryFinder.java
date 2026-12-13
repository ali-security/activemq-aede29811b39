/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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
package org.apache.activemq.util;

import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * A {@link FactoryFinder} that only creates objects of a required type and
 * that does not allow the given key to escape the configured directory.
 *
 * The objects are still created by the configured
 * {@link FactoryFinder.ObjectFactory}, so this works the same in standalone
 * and OSGi environments.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-33227">CVE-2026-33227</a>
 */
public class TypedFactoryFinder<T> {

    // Used to create objects using an already resolved full service path
    private static final FactoryFinder SERVICE_FINDER = new FactoryFinder("");

    private final String path;
    private final Class<T> requiredType;

    /**
     * @param path The path to search for impls
     * @param requiredType Required interface type that any impl must implement
     */
    public TypedFactoryFinder(String path, Class<T> requiredType) {
        if (path == null) {
            throw new NullPointerException("path");
        }
        if (requiredType == null) {
            throw new NullPointerException("requiredType");
        }
        this.path = path;
        this.requiredType = requiredType;
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        final Object instance = SERVICE_FINDER.newInstance(resolvePath(key));
        if (instance != null) {
            validateClass(instance.getClass(), requiredType);
        }
        return requiredType.cast(instance);
    }

    Class<T> getRequiredType() {
        return requiredType;
    }

    String resolvePath(final String key) throws InstantiationException {
        if (key == null) {
            throw new InstantiationException("Provided key may not be null");
        }

        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath;
        try {
            resolvedPath = Paths.get(path).resolve(key).normalize();
        } catch (InvalidPathException e) {
            throw new InstantiationException("Provided key is not a valid path: " + e.getMessage());
        }

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }

        // replace any backslashes with forward slashes (may happen in some Windows versions)
        return resolvedPath.toString().replace("\\", "/");
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    public static <T> void validateClass(Class<?> clazz, Class<T> requiredType) throws InstantiationException {
        // Validate the loaded class is a subclass of the right type
        if (!requiredType.isAssignableFrom(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not assignable to " + requiredType);
        }
    }
}

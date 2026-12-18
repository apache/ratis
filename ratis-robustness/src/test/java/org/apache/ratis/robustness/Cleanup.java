/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.ratis.robustness;

/** Close all resources, retaining the first failure and suppressing later failures. */
public final class Cleanup {
  private Cleanup() {
  }

  public static void close(AutoCloseable... resources) throws Exception {
    close(null, resources);
  }

  /** Close resources in a finally block without replacing a failure already being thrown. */
  public static void close(Throwable original, AutoCloseable... resources) throws Exception {
    Throwable failure = original;
    for (AutoCloseable resource : resources) {
      try {
        resource.close();
      } catch (Exception | Error error) {
        if (failure == null) {
          failure = error;
        } else if (failure != error) {
          failure.addSuppressed(error);
        }
      }
    }
    if (original == null) {
      if (failure instanceof Exception) {
        throw (Exception)failure;
      }
      if (failure instanceof Error) {
        throw (Error)failure;
      }
    }
  }
}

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

import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.gson.JsonElement;

/**
 * Defines a workload's history payloads independently of recording and Raft RPC completion.
 * Implementations must be thread-safe; decoding or encoding an invalid reply must throw.
 * JSON null is represented by JsonNull, while a missing output denotes an uncertain operation.
 */
public interface HistoryAdapter<I, O> {
  String getModel();

  JsonElement getInitialState();

  String getFunction(I request);

  JsonElement encodeInput(I request);

  O decodeReply(Message message);

  JsonElement encodeOutput(O reply);
}

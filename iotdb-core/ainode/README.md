<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# Apache IoTDB AINode

## Python dependencies

AINode requires Python 3.11 and uses Torch 2.14.1, setuptools 84.2.1, and
PyInstaller 6.22.3. Linux selects the official Torch CUDA 12.6 wheels from
`https://download.pytorch.org/whl/cu126` to retain Volta GPU support. This source
is explicit and applies only to Torch; other dependencies continue to resolve
from PyPI. macOS and Windows use the Torch 2.14.1 wheels from PyPI.

The dependency regression tests cover invalid PackedSequence and LSTM inputs,
TorchScript annotations, and model serialization. Run them and the Sundial
parameter and gradient tests from this directory in the AINode environment:

```bash
python -m unittest discover -s tests -p 'test_dependency_security.py'
python -m unittest discover -s tests -p 'test_sundial_flow_loss.py'
```

These source tests do not validate the packaged executable or GPU support.
The `Cluster IT - 1C1D1A` workflow builds and exercises the packaged AINode,
runs the Python tests, checks the Torch wheel's `sm_70` support, and executes a
CUDA tensor operation on the GPU runner.

## Input limits and serving defaults

Table `FORECAST`, table `CLASSIFY`, and tree `FORECAST` retain the latest input
rows by timestamp, up to `dn_ainode_max_input_length` in the DataNode
`iotdb-system.properties` file. The default is 2880 rows. Retained rows are
sent in ascending timestamp order; if the cutoff contains duplicate timestamps,
later arrivals are retained first and the retained duplicates keep their arrival
order. Input preservation still returns all original rows. Configure the same
positive limit on every DataNode and restart them after changing it.

The AINode `iotdb-ainode.properties` file exposes these independent limits:

| Property | Default | Purpose |
| --- | ---: | --- |
| `ain_inference_max_output_length` | 2880 | Maximum requested prediction length. The minimum is one step. |
| `ain_rpc_max_frame_size` | 16384000 | Maximum frame received by the AINode RPC server, in bytes. |
| `ain_config_node_max_frame_size` | 16384000 | Maximum frame received by the AINode ConfigNode client, in bytes. |

All limits must be positive integers; frame limits cannot exceed 1073741823.
Invalid configured limits fail startup. Raising a transport limit does not
increase model context length or the input/output limits. The DataNode receive
limit is separately controlled by `dn_thrift_max_frame_size`; size both ends for
the actual request and response and available memory.

Numeric result encoding is enabled by default through
`AINODE_RESULT_CODEC=numpy`. Supported numeric matrices use bulk column
encoding with the same wire values; other inputs keep the existing encoding
behavior. Set `AINODE_RESULT_CODEC=pandas` to select the legacy encoder.
`AINODE_RESULT_FORMAT` remains independent and defaults to Tensor results.

Additional RPC frontend processes remain disabled by default
(`AINODE_FRONTEND_PROCESSES=0`). Enable them explicitly for workloads that
benefit from parallel input preparation; they share the model pool rather than
loading a model copy per frontend. Table `FORECAST` accepts multiple target
columns when the model supports them. Options supplied through `MODEL_OPTIONS`
reach all pipeline stages in both unloaded CPU execution and loaded-model
execution. Timer-XL and Sundial accept `revin` as a Boolean or a case-insensitive
`true`/`false` string. Other values return an error.

If a model process exits unexpectedly or its result channel fails, AINode
temporarily rejects new inference and model-management requests while it retires
the old model pools. Once all old processes and result readers have exited,
pending requests fail and AINode rebuilds the models requested by accepted
`LOAD`/`UNLOAD` commands. Each device hosts one model worker. A `LOAD` on an
occupied device leaves its current model in place, including after recovery.
New requests use the replacement pools after their
readiness checks pass; failed requests are not replayed. Recovery has a bounded
retry budget. If cleanup or model loading cannot be confirmed, inference stays
unavailable and the service must be restarted. Ordinary model-option errors
remain request errors and do not trigger recovery.

## Optional FP32 execution backend

The PyTorch FP32 backend is off by default. Custom integrations can set
`AINODE_FP32_EXECUTION=compile` and `TRITON_F32_DEFAULT=ieee` before starting a
fresh, isolated CUDA model worker. Optimization requires both the environment
setting and Triton's effective FP32 setting to be `ieee`. Enabling the backend
sets process-wide float32 matmul precision to `highest`, disables TF32, and
selects math-only scaled dot-product attention. Use fresh, isolated compiler
cache directories to avoid artifacts built with other precision settings.

The standard AINode worker has no preparation hook. Setting the environment
variables alone leaves model calls on the original eager path. A custom
integration prepares its representative workload after loading the pipeline and
before accepting traffic. Put the model in evaluation mode and keep gradients
disabled throughout preparation.

```python
import torch

backend = getattr(pipeline.model, "_ainode_execution", None)
if backend is not None:
    pipeline.model.eval()
    with torch.no_grad(), backend.prepare_calls():
        pipeline.forecast(real_inputs, **real_options)
    preparation_stats = backend.snapshot()
```

Each model instance can prepare one forward signature, including tensor shapes
and scalar options. The slot holds either a successful
preparation or a recorded preparation failure. Other signatures, unsupported
devices or dtypes, and compiler guard misses use eager execution. Requests never
trigger new compilation.

Preparation runs the forward method multiple times and adds to startup time.
Use a side-effect-free workload. The backend preserves supported random number
generator states, rejects detectable Python mutations and hooks, and checks
parameters and buffers. If a probe changes tensor state, it restores the values
where possible and aborts preparation. `snapshot()` reports precision settings,
compiled segment executions, guard fallbacks, and rejection reasons.

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
import os
import re

from iotdb.ainode.core.constant import (
    AINODE_BUILD_INFO,
    AINODE_CLUSTER_INGRESS_ADDRESS,
    AINODE_CLUSTER_INGRESS_PASSWORD,
    AINODE_CLUSTER_INGRESS_PORT,
    AINODE_CLUSTER_INGRESS_USERNAME,
    AINODE_CLUSTER_NAME,
    AINODE_CONF_DIRECTORY_NAME,
    AINODE_CONF_FILE_NAME,
    AINODE_CONF_GIT_FILE_NAME,
    AINODE_CONF_POM_FILE_NAME,
    AINODE_INFERENCE_BATCH_INTERVAL_IN_MS,
    AINODE_INFERENCE_EXTRA_MEMORY_RATIO,
    AINODE_INFERENCE_MAX_OUTPUT_LENGTH,
    AINODE_INFERENCE_MEMORY_USAGE_RATIO,
    AINODE_INFERENCE_MODEL_MEM_USAGE_MAP,
    AINODE_LOG_DIR,
    AINODE_MODELS_BUILTIN_DIR,
    AINODE_MODELS_DIR,
    AINODE_RPC_ADDRESS,
    AINODE_RPC_PORT,
    AINODE_SYSTEM_DIR,
    AINODE_SYSTEM_FILE_NAME,
    AINODE_TARGET_CONFIG_NODE_LIST,
    AINODE_THRIFT_COMPRESSION_ENABLED,
    AINODE_VERSION_INFO,
)
from iotdb.ainode.core.exception import BadNodeUrlException
from iotdb.ainode.core.log import Logger
from iotdb.ainode.core.util.decorator import singleton
from iotdb.thrift.common.ttypes import TEndPoint

logger = Logger()


class AINodeConfig(object):
    def __init__(self):
        self._version_info = AINODE_VERSION_INFO
        self._build_info = AINODE_BUILD_INFO

        # Cluster configuration
        self._ainode_id = 0
        self._cluster_name = AINODE_CLUSTER_NAME
        self._ain_target_config_node_list: TEndPoint = AINODE_TARGET_CONFIG_NODE_LIST
        self._ain_rpc_address: str = AINODE_RPC_ADDRESS
        self._ain_rpc_port: int = AINODE_RPC_PORT
        self._ain_rpc_max_concurrent_client_num: int = 256
        self._ain_rpc_max_frame_size: int = 16384000
        self._ain_config_node_max_frame_size: int = 16384000
        self._ain_inference_max_inflight: int = 256
        self._ain_inference_timeout_ms: int = 60000
        self._ain_inference_timeout_grace_ms: int = 5000
        self._ain_inference_batch_max_requests: int = 32
        self._ain_inference_batch_input_points: int = 65536
        self._ain_cluster_ingress_address = AINODE_CLUSTER_INGRESS_ADDRESS
        self._ain_cluster_ingress_port = AINODE_CLUSTER_INGRESS_PORT
        self._ain_cluster_ingress_username = AINODE_CLUSTER_INGRESS_USERNAME
        self._ain_cluster_ingress_password = AINODE_CLUSTER_INGRESS_PASSWORD

        # Inference configuration
        self._ain_inference_batch_interval_in_ms: int = (
            AINODE_INFERENCE_BATCH_INTERVAL_IN_MS
        )
        self._ain_inference_max_output_length: int = AINODE_INFERENCE_MAX_OUTPUT_LENGTH
        self._ain_inference_model_mem_usage_map: dict[str, int] = (
            AINODE_INFERENCE_MODEL_MEM_USAGE_MAP
        )
        self._ain_inference_memory_usage_ratio: float = (
            AINODE_INFERENCE_MEMORY_USAGE_RATIO
        )
        self._ain_inference_extra_memory_ratio: float = (
            AINODE_INFERENCE_EXTRA_MEMORY_RATIO
        )
        # log directory
        self._ain_logs_dir: str = AINODE_LOG_DIR

        # cache size for ingress dataloader (MB)
        self._ain_data_cache_size = 50

        # Directory to save models
        self._ain_models_dir = AINODE_MODELS_DIR
        self._ain_models_builtin_dir = AINODE_MODELS_BUILTIN_DIR
        self._ain_system_dir = AINODE_SYSTEM_DIR

        # Whether to enable compression for thrift
        self._ain_thrift_compression_enabled = AINODE_THRIFT_COMPRESSION_ENABLED

        # use for ssl
        self._ain_cluster_ingress_ssl_enabled = False
        self._ain_internal_ssl_enabled = False
        self._ain_thrift_ssl_cert_file = None
        self._ain_thrift_ssl_key_file = None

        # Cache number of model storage to avoid repeated loading
        self._ain_model_storage_cache_size = 30

    def get_cluster_name(self) -> str:
        return self._cluster_name

    def set_cluster_name(self, cluster_name: str) -> None:
        self._cluster_name = cluster_name

    def get_version_info(self) -> str:
        return self._version_info

    def get_ainode_id(self) -> int:
        return self._ainode_id

    def set_ainode_id(self, ainode_id: int) -> None:
        self._ainode_id = ainode_id

    def get_build_info(self) -> str:
        return self._build_info

    def set_build_info(self, build_info: str) -> None:
        self._build_info = build_info

    def get_ain_data_storage_cache_size(self) -> int:
        return self._ain_data_cache_size

    def set_ain_data_cache_size(self, ain_data_cache_size: int) -> None:
        self._ain_data_cache_size = ain_data_cache_size

    def set_version_info(self, version_info: str) -> None:
        self._version_info = version_info

    def get_ain_rpc_address(self) -> str:
        return self._ain_rpc_address

    def set_ain_rpc_address(self, ain_rpc_address: str) -> None:
        self._ain_rpc_address = ain_rpc_address

    def get_ain_inference_max_inflight(self) -> int:
        return self._ain_inference_max_inflight

    def set_ain_inference_max_inflight(self, value: int) -> None:
        if value <= 0:
            raise ValueError("ain_inference_max_inflight must be positive")
        self._ain_inference_max_inflight = value

    def get_ain_inference_timeout_ms(self) -> int:
        return self._ain_inference_timeout_ms

    def set_ain_inference_timeout_ms(self, value: int) -> None:
        if value <= 0:
            raise ValueError("ain_inference_timeout_ms must be positive")
        self._ain_inference_timeout_ms = value

    def get_ain_inference_timeout_grace_ms(self) -> int:
        return self._ain_inference_timeout_grace_ms

    def set_ain_inference_timeout_grace_ms(self, value: int) -> None:
        if value <= 0:
            raise ValueError("ain_inference_timeout_grace_ms must be positive")
        self._ain_inference_timeout_grace_ms = value

    def get_ain_inference_batch_max_requests(self) -> int:
        return self._ain_inference_batch_max_requests

    def set_ain_inference_batch_max_requests(self, value: int) -> None:
        if value < 1:
            raise ValueError("ain_inference_batch_max_requests must be positive")
        self._ain_inference_batch_max_requests = value

    def get_ain_inference_batch_input_points(self) -> int:
        return self._ain_inference_batch_input_points

    def set_ain_inference_batch_input_points(self, value: int) -> None:
        if value < 1:
            raise ValueError("ain_inference_batch_input_points must be positive")
        self._ain_inference_batch_input_points = value

    def get_ain_rpc_max_concurrent_client_num(self) -> int:
        return self._ain_rpc_max_concurrent_client_num

    def set_ain_rpc_max_concurrent_client_num(self, value: int) -> None:
        if value < 1:
            raise ValueError("ain_rpc_max_concurrent_client_num must be positive")
        self._ain_rpc_max_concurrent_client_num = value

    def get_ain_rpc_port(self) -> int:
        return self._ain_rpc_port

    def get_ain_rpc_max_frame_size(self) -> int:
        return self._ain_rpc_max_frame_size

    def set_ain_rpc_max_frame_size(self, value: int) -> None:
        if not 0 < value <= 0x3FFFFFFF:
            raise ValueError("ain_rpc_max_frame_size must be between 1 and 1073741823")
        self._ain_rpc_max_frame_size = value

    def get_ain_config_node_max_frame_size(self) -> int:
        return self._ain_config_node_max_frame_size

    def set_ain_config_node_max_frame_size(self, value: int) -> None:
        if not 0 < value <= 0x3FFFFFFF:
            raise ValueError(
                "ain_config_node_max_frame_size must be between 1 and 1073741823"
            )
        self._ain_config_node_max_frame_size = value

    def set_ain_rpc_port(self, ain_rpc_port: int) -> None:
        self._ain_rpc_port = ain_rpc_port

    def get_ain_inference_batch_interval_in_ms(self) -> int:
        return self._ain_inference_batch_interval_in_ms

    def set_ain_inference_batch_interval_in_ms(
        self, ain_inference_batch_interval_in_ms: int
    ) -> None:
        self._ain_inference_batch_interval_in_ms = ain_inference_batch_interval_in_ms

    def get_ain_inference_max_output_length(self) -> int:
        return self._ain_inference_max_output_length

    def set_ain_inference_max_output_length(
        self, ain_inference_max_output_length: int
    ) -> None:
        if ain_inference_max_output_length <= 0:
            raise ValueError("ain_inference_max_output_length must be positive")
        self._ain_inference_max_output_length = ain_inference_max_output_length

    def get_ain_inference_model_mem_usage_map(self) -> dict[str, int]:
        return self._ain_inference_model_mem_usage_map

    def set_ain_inference_model_mem_usage_map(
        self, ain_inference_model_mem_usage_map: dict[str, int]
    ) -> None:
        self._ain_inference_model_mem_usage_map = ain_inference_model_mem_usage_map

    def get_ain_inference_memory_usage_ratio(self) -> float:
        return self._ain_inference_memory_usage_ratio

    def set_ain_inference_memory_usage_ratio(
        self, ain_inference_memory_usage_ratio: float
    ) -> None:
        self._ain_inference_memory_usage_ratio = ain_inference_memory_usage_ratio

    def get_ain_inference_extra_memory_ratio(self) -> float:
        return self._ain_inference_extra_memory_ratio

    def set_ain_inference_extra_memory_ratio(
        self, ain_inference_extra_memory_ratio: float
    ) -> None:
        self._ain_inference_extra_memory_ratio = ain_inference_extra_memory_ratio

    def get_ain_logs_dir(self) -> str:
        return self._ain_logs_dir

    def set_ain_logs_dir(self, ain_logs_dir: str) -> None:
        self._ain_logs_dir = ain_logs_dir

    def get_ain_models_dir(self) -> str:
        return self._ain_models_dir

    def set_ain_models_dir(self, ain_models_dir: str) -> None:
        self._ain_models_dir = ain_models_dir

    def get_ain_models_builtin_dir(self) -> str:
        return self._ain_models_builtin_dir

    def set_ain_models_builtin_dir(self, ain_models_builtin_dir: str) -> None:
        self._ain_models_builtin_dir = ain_models_builtin_dir

    def get_ain_system_dir(self) -> str:
        return self._ain_system_dir

    def set_ain_system_dir(self, ain_system_dir: str) -> None:
        self._ain_system_dir = ain_system_dir

    def get_ain_thrift_compression_enabled(self) -> bool:
        return self._ain_thrift_compression_enabled

    def set_ain_thrift_compression_enabled(
        self, ain_thrift_compression_enabled: int
    ) -> None:
        self._ain_thrift_compression_enabled = ain_thrift_compression_enabled

    def get_ain_cluster_ingress_ssl_enabled(self) -> bool:
        return self._ain_cluster_ingress_ssl_enabled

    def set_ain_cluster_ingress_ssl_enabled(
        self, ain_cluster_ingress_ssl_enabled: int
    ) -> None:
        self._ain_cluster_ingress_ssl_enabled = ain_cluster_ingress_ssl_enabled

    def get_ain_internal_ssl_enabled(self) -> bool:
        return self._ain_internal_ssl_enabled

    def set_ain_internal_ssl_enabled(self, ain_internal_ssl_enabled: int) -> None:
        self._ain_internal_ssl_enabled = ain_internal_ssl_enabled

    def get_ain_thrift_ssl_cert_file(self) -> str:
        return self._ain_thrift_ssl_cert_file

    def set_ain_thrift_ssl_cert_file(self, ain_thrift_ssl_cert_file: str) -> None:
        self._ain_thrift_ssl_cert_file = ain_thrift_ssl_cert_file

    def get_ain_thrift_ssl_key_file(self) -> str:
        return self._ain_thrift_ssl_key_file

    def set_ain_thrift_ssl_key_file(self, ain_thrift_ssl_key_file: str) -> None:
        self._ain_thrift_ssl_key_file = ain_thrift_ssl_key_file

    def get_ain_model_storage_cache_size(self) -> int:
        return self._ain_model_storage_cache_size

    def get_ain_target_config_node_list(self) -> TEndPoint:
        return self._ain_target_config_node_list

    def set_ain_target_config_node_list(self, ain_target_config_node_list: str) -> None:
        self._ain_target_config_node_list = parse_endpoint_url(
            ain_target_config_node_list
        )

    def get_ain_cluster_ingress_address(self) -> str:
        return self._ain_cluster_ingress_address

    def set_ain_cluster_ingress_address(self, ain_cluster_ingress_address: str) -> None:
        self._ain_cluster_ingress_address = ain_cluster_ingress_address

    def get_ain_cluster_ingress_port(self) -> int:
        return self._ain_cluster_ingress_port

    def set_ain_cluster_ingress_port(self, ain_cluster_ingress_port: int) -> None:
        self._ain_cluster_ingress_port = ain_cluster_ingress_port

    def get_ain_cluster_ingress_username(self) -> str:
        return self._ain_cluster_ingress_username

    def set_ain_cluster_ingress_username(
        self, ain_cluster_ingress_username: str
    ) -> None:
        self._ain_cluster_ingress_username = ain_cluster_ingress_username

    def get_ain_cluster_ingress_password(self) -> str:
        return self._ain_cluster_ingress_password

    def set_ain_cluster_ingress_password(
        self, ain_cluster_ingress_password: str
    ) -> None:
        self._ain_cluster_ingress_password = ain_cluster_ingress_password


@singleton
class AINodeDescriptor(object):
    def __init__(self):
        self._config = AINodeConfig()
        self._load_config_from_file()
        logger.info("AINodeDescriptor is init successfully.")

    def _load_config_from_file(self) -> None:
        system_properties_file = os.path.join(
            self._config.get_ain_system_dir(), AINODE_SYSTEM_FILE_NAME
        )
        if os.path.exists(system_properties_file):
            system_configs = load_properties(system_properties_file)
            if "ainode_id" in system_configs:
                self._config.set_ainode_id(int(system_configs["ainode_id"]))

        git_file = os.path.join(AINODE_CONF_DIRECTORY_NAME, AINODE_CONF_GIT_FILE_NAME)
        if os.path.exists(git_file):
            git_configs = load_properties(git_file)
            if "git.commit.id.abbrev" in git_configs:
                build_info = git_configs["git.commit.id.abbrev"]
                if "git.dirty" in git_configs:
                    if git_configs["git.dirty"] == "true":
                        build_info += "-dev"
                self._config.set_build_info(build_info)

        pom_file = os.path.join(AINODE_CONF_DIRECTORY_NAME, AINODE_CONF_POM_FILE_NAME)
        if os.path.exists(pom_file):
            pom_configs = load_properties(pom_file)
            if "version" in pom_configs:
                self._config.set_version_info(pom_configs["version"])

        conf_file = os.path.join(AINODE_CONF_DIRECTORY_NAME, AINODE_CONF_FILE_NAME)
        if not os.path.exists(conf_file):
            logger.info(
                "Cannot find AINode config file '{}', use default configuration.".format(
                    conf_file
                )
            )
            return

        try:
            file_configs = load_properties(conf_file)
        except Exception as error:
            logger.warning("Cannot read AINode conf file: {}".format(error))
            return

        for key, setter in (
            ("ain_rpc_max_frame_size", self._config.set_ain_rpc_max_frame_size),
            (
                "ain_config_node_max_frame_size",
                self._config.set_ain_config_node_max_frame_size,
            ),
            (
                "ain_inference_max_output_length",
                self._config.set_ain_inference_max_output_length,
            ),
        ):
            if key in file_configs:
                setter(int(file_configs[key]))

        # noinspection PyBroadException
        try:
            config_keys = file_configs.keys()

            if "ain_rpc_address" in config_keys:
                self._config.set_ain_rpc_address(file_configs["ain_rpc_address"])

            if "ain_inference_max_inflight" in config_keys:
                self._config.set_ain_inference_max_inflight(
                    int(file_configs["ain_inference_max_inflight"])
                )
            if "ain_inference_timeout_ms" in config_keys:
                self._config.set_ain_inference_timeout_ms(
                    int(file_configs["ain_inference_timeout_ms"])
                )
            if "ain_inference_timeout_grace_ms" in config_keys:
                self._config.set_ain_inference_timeout_grace_ms(
                    int(file_configs["ain_inference_timeout_grace_ms"])
                )
            if "ain_inference_batch_max_requests" in config_keys:
                self._config.set_ain_inference_batch_max_requests(
                    int(file_configs["ain_inference_batch_max_requests"])
                )
            if "ain_inference_batch_input_points" in config_keys:
                self._config.set_ain_inference_batch_input_points(
                    int(file_configs["ain_inference_batch_input_points"])
                )
            if "ain_rpc_max_concurrent_client_num" in config_keys:
                self._config.set_ain_rpc_max_concurrent_client_num(
                    int(file_configs["ain_rpc_max_concurrent_client_num"])
                )

            if "ain_rpc_port" in config_keys:
                self._config.set_ain_rpc_port(int(file_configs["ain_rpc_port"]))

            if "ain_inference_batch_interval_in_ms" in config_keys:
                self._config.set_ain_inference_batch_interval_in_ms(
                    int(file_configs["ain_inference_batch_interval_in_ms"])
                )

            if "ain_inference_model_mem_usage_map" in config_keys:
                self._config.set_ain_inference_model_mem_usage_map(
                    eval(file_configs["ain_inference_model_mem_usage_map"])
                )

            if "ain_inference_memory_usage_ratio" in config_keys:
                self._config.set_ain_inference_memory_usage_ratio(
                    float(file_configs["ain_inference_memory_usage_ratio"])
                )

            if "ain_inference_extra_memory_ratio" in config_keys:
                self._config.set_ain_inference_extra_memory_ratio(
                    float(file_configs["ain_inference_extra_memory_ratio"])
                )

            if "ain_models_dir" in config_keys:
                self._config.set_ain_models_dir(file_configs["ain_models_dir"])

            if "ain_models_builtin_dir" in config_keys:
                self._config.set_ain_models_builtin_dir(
                    file_configs["ain_models_builtin_dir"]
                )

            if "ain_system_dir" in config_keys:
                self._config.set_ain_system_dir(file_configs["ain_system_dir"])

            if "ain_seed_config_node" in config_keys:
                self._config.set_ain_target_config_node_list(
                    file_configs["ain_seed_config_node"]
                )

            if "cluster_name" in config_keys:
                self._config.set_cluster_name(file_configs["cluster_name"])

            if "ain_thrift_compression_enabled" in config_keys:
                self._config.set_ain_thrift_compression_enabled(
                    int(file_configs["ain_thrift_compression_enabled"])
                )

            if "ain_cluster_ingress_ssl_enabled" in config_keys:
                self._config.set_ain_cluster_ingress_ssl_enabled(
                    int(file_configs["ain_cluster_ingress_ssl_enabled"])
                )

            if "ain_thrift_ssl_cert_file" in config_keys:
                self._config.set_ain_thrift_ssl_cert_file(
                    file_configs["ain_thrift_ssl_cert_file"]
                )

            if "ain_thrift_ssl_key_file" in config_keys:
                self._config.set_ain_thrift_ssl_key_file(
                    file_configs["ain_thrift_ssl_key_file"]
                )

            if "ain_logs_dir" in config_keys:
                log_dir = file_configs["ain_logs_dir"]
                self._config.set_ain_logs_dir(log_dir)

            if "ain_cluster_ingress_address" in config_keys:
                self._config.set_ain_cluster_ingress_address(
                    file_configs["ain_cluster_ingress_address"]
                )

            if "ain_cluster_ingress_port" in config_keys:
                self._config.set_ain_cluster_ingress_port(
                    int(file_configs["ain_cluster_ingress_port"])
                )

            if "ain_cluster_ingress_username" in config_keys:
                self._config.set_ain_cluster_ingress_username(
                    file_configs["ain_cluster_ingress_username"]
                )

            if "ain_cluster_ingress_password" in config_keys:
                self._config.set_ain_cluster_ingress_password(
                    file_configs["ain_cluster_ingress_password"]
                )

        except BadNodeUrlException:
            logger.warning("Cannot load AINode conf file, use default configuration.")

        except Exception as e:
            logger.warning(
                "Cannot load AINode conf file caused by: {}, use default configuration. ".format(
                    e
                )
            )

    def get_config(self) -> AINodeConfig:
        return self._config


def unescape_java_properties(value: str) -> str:
    """Undo Java Properties escaping rules"""
    value = value.replace("\\t", "\t")
    value = value.replace("\\n", "\n")
    value = value.replace("\\r", "\r")
    value = value.replace("\\\\", "\\")
    value = re.sub(r"\\([:=\s])", r"\1", value)
    return value


def load_properties(filepath, sep="=", comment_char="#"):
    """
    Read the file passed as parameter as a properties file.
    """
    props = {}
    with open(filepath, "rt", encoding="utf-8") as f:
        for line in f:
            l = line.strip()
            if l and not l.startswith(comment_char):
                key_value = l.split(sep, 1)
                key = key_value[0].strip()
                value = key_value[1].strip().strip('"')
                value = unescape_java_properties(value)
                props[key] = value
    return props


def parse_endpoint_url(endpoint_url: str) -> TEndPoint:
    """Parse TEndPoint from a given endpoint url.
    Args:
        endpoint_url: an endpoint url, format: host:port or [ipv6]:port
    Returns:
        TEndPoint
    Raises:
        BadNodeUrlException
    """
    if endpoint_url.startswith("["):
        end_index = endpoint_url.find("]")
        if end_index <= 1 or end_index + 1 >= len(endpoint_url):
            raise BadNodeUrlException(endpoint_url)
        if endpoint_url[end_index + 1] != ":":
            raise BadNodeUrlException(endpoint_url)
        split = [endpoint_url[1:end_index], endpoint_url[end_index + 2 :]]
    else:
        if "[" in endpoint_url or "]" in endpoint_url:
            raise BadNodeUrlException(endpoint_url)
        split = endpoint_url.rsplit(":", 1)

    if len(split) != 2:
        raise BadNodeUrlException(endpoint_url)

    ip = split[0]
    try:
        port = int(split[1])
        result = TEndPoint(ip, port)
        return result
    except ValueError:
        raise BadNodeUrlException(endpoint_url)

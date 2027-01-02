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

from decimal import Decimal, ROUND_HALF_UP

# for package
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.tsfile.utils.date_utils import parse_int_to_date
from iotdb.utils.rpc_utils import convert_to_timestamp, isoformat
import numpy as np
import pandas as pd


def _format_object_string(value):
    """Formats an OBJECT wire payload ([8-byte big-endian size][internal path]) as a summary."""
    size = int.from_bytes(value[:8], "big")
    if size < 1024:
        return f"(Object) {size} B"
    for unit, divisor in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if size >= divisor:
            # Java Formatter rounds halfway values up, e.g. 1.125 KB to 1.13 KB.
            amount = Decimal(str(size / divisor)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            return f"(Object) {amount} {unit}"


def _cast_float_to_int(value, np_type):
    """Casts a float/double to int with Java's (int)/(long) semantics: NaN -> 0, ±inf/out-of-range
    clamps to the destination bounds."""
    info = np.iinfo(np_type)
    if np.isnan(value):
        return np_type(0)
    if value >= info.max:
        return np_type(info.max)
    if value <= info.min:
        return np_type(info.min)
    return np_type(value)


class VariantValue(object):
    """A VARIANT cell carrying its row-level type and encoded value."""

    def __init__(self, data_type, value):
        self.data_type = data_type
        self.value = value

    def to_python(self, timezone=None, precision=None):
        return Field(
            self.data_type, self.value, timezone=timezone, precision=precision
        ).get_object_value(self.data_type)


class Field(object):
    def __init__(self, data_type, value=None, timezone=None, precision=None):
        """
        :param data_type: TSDataType
        """
        self.__data_type = data_type
        self.value = value
        self.__timezone = timezone
        self.__precision = precision
        self.__is_variant_value = False

    @staticmethod
    def copy(field):
        output = Field(
            field.get_data_type(),
            timezone=field.__timezone,
            precision=field.__precision,
        )
        output.__is_variant_value = field.__is_variant_value
        if output.get_data_type() is not None:
            if output.get_data_type() == TSDataType.BOOLEAN:
                output.set_bool_value(field.get_bool_value())
            elif (
                output.get_data_type() == TSDataType.INT32
                or output.get_data_type() == TSDataType.DATE
            ):
                output.set_int_value(field.get_int_value())
            elif (
                output.get_data_type() == TSDataType.INT64
                or output.get_data_type() == TSDataType.TIMESTAMP
            ):
                output.set_long_value(field.get_long_value())
            elif output.get_data_type() == TSDataType.FLOAT:
                output.set_float_value(field.get_float_value())
            elif output.get_data_type() == TSDataType.DOUBLE:
                output.set_double_value(field.get_double_value())
            elif (
                output.get_data_type() == TSDataType.TEXT
                or output.get_data_type() == TSDataType.STRING
            ):
                output.set_binary_value(field.get_binary_value())
            elif output.get_data_type() == TSDataType.BLOB:
                output.set_binary_value(field.get_binary_value())
            elif output.get_data_type() in (TSDataType.OBJECT, TSDataType.VARIANT):
                # Keep the descriptor internally. Public binary reads reject OBJECT.
                output.value = field.value
            else:
                raise Exception(
                    "unsupported data type {}".format(output.get_data_type())
                )
        return output

    def get_data_type(self):
        return self.__data_type

    def is_null(self):
        return self.__data_type is None or self.value is None or self.value is pd.NA

    def set_bool_value(self, value: bool):
        self.value = value

    def get_bool_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if (
            self.__data_type != TSDataType.BOOLEAN
            or self.value is None
            or self.value is pd.NA
        ):
            return None
        return self.value

    def set_int_value(self, value: int):
        self.value = value

    def get_int_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.value is None or self.value is pd.NA:
            return None
        if self.__is_variant_value and self.__data_type in (
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
        ):
            if self.__data_type in (TSDataType.FLOAT, TSDataType.DOUBLE):
                return _cast_float_to_int(self.value, np.int32)
            return np.asarray(self.value).astype(np.int32).item()
        if self.__data_type != TSDataType.INT32 and self.__data_type != TSDataType.DATE:
            return None
        return np.int32(self.value)

    def set_long_value(self, value: int):
        self.value = value

    def get_long_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.value is None or self.value is pd.NA:
            return None
        if self.__is_variant_value and self.__data_type in (
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
        ):
            if self.__data_type in (TSDataType.FLOAT, TSDataType.DOUBLE):
                return _cast_float_to_int(self.value, np.int64)
            return np.asarray(self.value).astype(np.int64).item()
        if (
            self.__data_type != TSDataType.INT64
            and self.__data_type != TSDataType.TIMESTAMP
        ):
            return None
        return np.int64(self.value)

    def set_float_value(self, value: float):
        self.value = value

    def get_float_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.value is None or self.value is pd.NA:
            return None
        if self.__is_variant_value and self.__data_type in (
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
        ):
            return np.float32(self.value)
        if self.__data_type != TSDataType.FLOAT:
            return None
        return np.float32(self.value)

    def set_double_value(self, value: float):
        self.value = value

    def get_double_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.value is None or self.value is pd.NA:
            return None
        if self.__is_variant_value and self.__data_type in (
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
        ):
            return np.float64(self.value)
        if self.__data_type != TSDataType.DOUBLE:
            return None
        return np.float64(self.value)

    def set_binary_value(self, value: bytes):
        self.value = value

    def get_binary_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.value is None or self.value is pd.NA:
            return None
        if not self.__is_variant_value:
            if self.__data_type == TSDataType.OBJECT:
                return None
            if (
                self.__data_type != TSDataType.TEXT
                and self.__data_type != TSDataType.STRING
                and self.__data_type != TSDataType.BLOB
            ):
                return None
            return self.value
        if self.__data_type == TSDataType.OBJECT:
            return None
        if self.__data_type in (TSDataType.TEXT, TSDataType.STRING, TSDataType.BLOB):
            return self.value
        if self.__data_type == TSDataType.BOOLEAN:
            return str(bool(self.value)).lower().encode("utf-8")
        if self.__data_type == TSDataType.DATE:
            return str(parse_int_to_date(self.value)).encode("utf-8")
        if self.__data_type in (
            TSDataType.INT32,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
        ):
            return str(int(self.value)).encode("utf-8")
        if self.__data_type == TSDataType.FLOAT:
            return str(np.float32(self.value)).encode("utf-8")
        if self.__data_type == TSDataType.DOUBLE:
            return str(np.float64(self.value)).encode("utf-8")
        return None

    def get_variant(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.__data_type != TSDataType.VARIANT:
            if self.__is_variant_value:
                return self
            return None
        if self.value is None or self.value is pd.NA:
            return None
        if not isinstance(self.value, VariantValue):
            raise RuntimeError("Invalid VARIANT value")
        field = Field(
            self.value.data_type,
            self.value.value,
            timezone=self.__timezone,
            precision=self.__precision,
        )
        field.__is_variant_value = True
        return field

    def get_variant_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if self.__data_type != TSDataType.VARIANT:
            if self.__is_variant_value:
                return self.get_object_value(self.__data_type)
            return None
        if self.value is None or self.value is pd.NA:
            return None
        if not isinstance(self.value, VariantValue):
            raise RuntimeError("Invalid VARIANT value")
        return self.value.to_python(self.__timezone, self.__precision)

    def get_timestamp_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if (
            self.__data_type != TSDataType.TIMESTAMP
            or self.value is None
            or self.value is pd.NA
        ):
            return None
        return convert_to_timestamp(self.value, self.__precision, self.__timezone)

    def get_date_value(self):
        if self.__data_type is None:
            raise Exception("Null Field Exception!")
        if (
            self.__data_type != TSDataType.DATE
            or self.value is None
            or self.value is pd.NA
        ):
            return None
        return parse_int_to_date(self.value)

    def get_string_value(self):
        if self.__data_type is None or self.value is None or self.value is pd.NA:
            return "None"
        # TEXT, STRING
        if self.__data_type == 5 or self.__data_type == 11:
            return self.value.decode("utf-8")
        # BLOB/OBJECT
        elif self.__data_type == 10:
            return "0x" + self.value.hex()
        elif self.__data_type == 12:
            return _format_object_string(self.value)
        # TIMESTAMP
        elif self.__data_type == 8:
            return isoformat(
                convert_to_timestamp(self.value, self.__precision, self.__timezone),
                self.__precision,
            )
        # Others
        else:
            return str(self.get_object_value(self.__data_type))

    def __str__(self):
        return self.get_string_value()

    def get_object_value(self, data_type):
        """
        :param data_type: TSDataType
        """
        if self.__data_type is None or self.value is None or self.value is pd.NA:
            return None
        if data_type == 0:
            return bool(self.value)
        elif data_type == 1:
            return np.int32(self.value)
        elif data_type == 2:
            return np.int64(self.value)
        elif data_type == 3:
            return np.float32(self.value)
        elif data_type == 4:
            return np.float64(self.value)
        elif data_type == 8:
            return convert_to_timestamp(self.value, self.__precision, self.__timezone)
        elif data_type == 9:
            return parse_int_to_date(self.value)
        elif data_type == 5 or data_type == 11:
            return self.value.decode("utf-8")
        elif data_type == 10:
            return self.value
        elif data_type == 12:
            return _format_object_string(self.value)
        elif data_type == TSDataType.VARIANT:
            return self.get_variant_value()
        else:
            raise RuntimeError("Unsupported data type:" + str(data_type))

    @staticmethod
    def get_field(value, data_type):
        """
        :param value: field value corresponding to the data type
        :param data_type: TSDataType
        """
        if value is None or value is pd.NA:
            return None
        field = Field(data_type, value)
        return field

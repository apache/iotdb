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

from sqlalchemy.exc import CompileError
from sqlalchemy.sql.compiler import SQLCompiler


class IoTDBSQLCompiler(SQLCompiler):
    def order_by_clause(self, select, **kw):
        """allow dialects to customize how ORDER BY is rendered."""

        order_by = select._order_by_clause._compiler_dispatch(self, **kw)
        if "Time" in order_by:
            return " ORDER BY " + order_by.replace('"', "")
        else:
            return ""

    def group_by_clause(self, select, **kw):
        if select._group_by_clauses:
            raise CompileError(
                "The IoTDB tree dialect cannot translate SQLAlchemy GROUP BY expressions"
            )
        return ""

    def _compose_select_body(
        self,
        text,
        select,
        compile_state,
        inner_columns,
        froms,
        byfrom,
        toplevel,
        kwargs,
    ):
        # Leave SELECT state management to SQLAlchemy. Adapt the rendered
        # projection while retaining the original positions for the cursor.
        measurements = []
        time_column_index = []
        time_column_names = []
        for index, column in enumerate(inner_columns):
            tokens = column.replace(self.preparer.initial_quote, "").split()
            if tokens == ["Time"] or tokens[:2] == ["Time", "AS"]:
                if len(tokens) > 3:
                    raise CompileError("Time aliases cannot contain whitespace")
                time_column_index.append(str(index))
                time_column_names.append(tokens[-1])
                continue

            if column.startswith("max("):
                column = column.replace("max(", "max_value(")
            elif column.startswith("min("):
                column = column.replace("min(", "min_value(")
            elif column.startswith("count(DISTINCT"):
                column = column.replace("count(DISTINCT", "count(")
            measurements.append(column)

        if time_column_index and not measurements:
            raise CompileError("Select at least one measurement alongside Time")

        # The DB-API cursor removes these lines and reinserts the timestamps.
        if time_column_index:
            measurements[-1] = (
                measurements[-1]
                + " \n FROM Time Index "
                + " ".join(time_column_index)
                + " \n FROM Time Name "
                + " ".join(time_column_names)
            )

        return super()._compose_select_body(
            text, select, compile_state, measurements, froms, byfrom, toplevel, kwargs
        )

    def visit_table(
        self,
        table,
        asfrom=False,
        iscrud=False,
        ashint=False,
        fromhints=None,
        use_schema=True,
        **kwargs,
    ):
        """
        IoTDB's table does not support quotation marks (e.g. select ** from `root.`)
        need to override this method
        """
        if asfrom or ashint:
            effective_schema = self.preparer.schema_for_object(table)

            if use_schema and effective_schema:
                ret = effective_schema + "." + table.name
            else:
                ret = table.name
            if fromhints and table in fromhints:
                ret = self.format_from_hint_text(ret, table, fromhints[table], iscrud)
            return ret
        else:
            return ""

    def visit_column(
        self, column, add_to_result_map=None, include_table=True, **kwargs
    ):
        """
        IoTDB's where statement does not support "table".column format(e.g. "table".column > 1)
        need to override this method to return the name of column directly
        """
        return column.name

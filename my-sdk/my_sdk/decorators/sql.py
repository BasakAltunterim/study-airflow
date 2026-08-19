from typing import Any, Callable, ClassVar, Collection, Mapping, Sequence

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.compat.sdk import (
    Context,
    DecoratedOperator,
    TaskDecorator,
    context_merge,
    determine_kwargs,
    task_decorator_factory,
)
from airflow.sdk.definitions._internal.types import SET_DURING_EXECUTION


class _SQLDecoratedOperator(DecoratedOperator, SQLExecuteQueryOperator):

    template_fields: Sequence[str] = (
        *DecoratedOperator.template_fields,
        *SQLExecuteQueryOperator.template_fields,
    )

    template_fields_renderers: ClassVar[dict[str, str]] = {
        **DecoratedOperator.template_fields_renderers,
        **SQLExecuteQueryOperator.template_fields_renderers,
    }

    custom_operator_name: str = "@task.sql"
    overwrite_rtif_after_execution: bool = True

    def __init__(
        self,
        *,
        python_callable: Callable,
        op_args: Collection[Any] | None = None,
        op_kwargs: Mapping[str, Any] | None = None,
        **kwargs,
    ) -> None:

        super().__init__(
            python_callable=python_callable,
            op_args=op_args,
            op_kwargs=op_kwargs,
            sql=SET_DURING_EXECUTION,
            **kwargs,
        )

    def execute(self, context: Context) -> Any:

        context_merge(context, self.op_kwargs)

        kwargs = determine_kwargs(
            self.python_callable,
            self.op_args,
            context,
        )

        self.sql = self.python_callable(
            *self.op_args,
            **kwargs,
        )

        if not isinstance(self.sql, (str, list)) or (
            isinstance(self.sql, str) and not self.sql.strip()
        ) or (
            isinstance(self.sql, list)
            and not all(
                isinstance(s, str) and s.strip()
                for s in self.sql
            )
        ):
            raise TypeError(
                "The returned value from the TaskFlow callable must be "
                "a non-empty string or a non-empty list of non-empty strings."
            )

        self.render_template_fields(context)

        return super().execute(context)

def sql_task(
    python_callable:Callable|None=None,
    **kwargs,
)->TaskDecorator:

   return task_decorator_factory(
       python_callable=python_callable,
       decorated_operator_class=_SQLDecoratedOperator,
       **kwargs
   )

from pydantic import BaseModel, ConfigDict, Field, model_validator


class SourceReference(BaseModel):
    model_config = ConfigDict(extra="forbid")

    file: str = Field(min_length=1)
    line: int | None = Field(default=None, ge=1)
    column: int | None = Field(default=None, ge=0)
    end_line: int | None = Field(default=None, ge=1)
    end_column: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def check_span(self) -> "SourceReference":
        if self.end_line is not None and (self.line is None or self.end_line < self.line):
            raise ValueError("source span ends before its start")
        if self.column is not None and self.line is None:
            raise ValueError("source column requires a start line")
        if self.end_column is not None and self.end_line is None:
            raise ValueError("source end column requires an end line")
        if self.line == self.end_line and self.column is not None and self.end_column is not None:
            if self.end_column < self.column:
                raise ValueError("source column span ends before its start")
        return self


class SourceExpression(BaseModel):
    model_config = ConfigDict(extra="forbid")

    positional: list[str] = Field(default_factory=list)
    keywords: dict[str, str] = Field(default_factory=dict)
    unpacked: list[str] = Field(default_factory=list)

from typing import Any
from pydantic import BaseModel, Field, model_validator

class IncidentEvent(BaseModel):
    eventId: str
    eventType: str
    payload: dict[str, Any] = Field(default_factory=dict)

class IncidentBundle(BaseModel):
    correlationId: str
    events: list[IncidentEvent]
    replayReport: dict[str, Any]
    violations: list[dict[str, Any]] = Field(default_factory=list)
    traces: list[dict[str, Any]] = Field(default_factory=list)
    runbooks: list[str] = Field(default_factory=list)

class Hypothesis(BaseModel):
    cause: str
    evidenceEventIds: list[str]
    confidence: float = Field(ge=0, le=1)

class Diagnosis(BaseModel):
    summary: str
    hypotheses: list[Hypothesis]
    recommendedChecks: list[str]
    automaticActions: list[str] = Field(default_factory=list, max_length=0)

    @model_validator(mode="after")
    def no_actions(self):
        if self.automaticActions:
            raise ValueError("automatic actions are forbidden")
        return self

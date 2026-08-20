from typing import Any
from pydantic import BaseModel, Field, model_validator

class IncidentEvent(BaseModel):
    eventId: str = Field(min_length=1,max_length=128)
    eventType: str = Field(min_length=1,max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)

class IncidentBundle(BaseModel):
    correlationId: str = Field(min_length=1,max_length=128)
    events: list[IncidentEvent] = Field(max_length=500)
    replayReport: dict[str, Any]
    violations: list[dict[str, Any]] = Field(default_factory=list,max_length=100)
    traces: list[dict[str, Any]] = Field(default_factory=list,max_length=500)
    runbooks: list[str] = Field(default_factory=list,max_length=50)

class Hypothesis(BaseModel):
    cause: str
    evidenceEventIds: list[str]
    confidence: float = Field(ge=0, le=1)

class Diagnosis(BaseModel):
    summary: str = Field(max_length=4000)
    hypotheses: list[Hypothesis]
    recommendedChecks: list[str] = Field(max_length=50)
    automaticActions: list[str] = Field(default_factory=list, max_length=0)

    @model_validator(mode="after")
    def no_actions(self):
        if self.automaticActions:
            raise ValueError("automatic actions are forbidden")
        return self

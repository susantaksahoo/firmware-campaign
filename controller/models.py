from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class TransferComplete(BaseModel):
    commandKey: str
    faultCode: int
    startTime: float | None = None
    completeTime: float | None = None


class InformRequest(BaseModel):
    deviceId: str
    firmwareVersion: str
    event: Literal["BOOT", "CONNECTION_REQUEST", "PERIODIC", "TRANSFER_COMPLETE"]
    transferComplete: TransferComplete | None = None


class CommandResponse(BaseModel):
    commandKey: str
    status: Literal["ACCEPTED", "REJECTED"]
    reason: str | None = None


class DeviceFilter(BaseModel):
    currentVersion: str = Field(min_length=1)


class CampaignCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    targetVersion: str = Field(min_length=1)
    imageUrl: str = Field(min_length=1)
    deviceFilter: DeviceFilter
    maxConcurrent: int = Field(ge=1)
    failureThresholdPercent: float = Field(gt=0, le=100)

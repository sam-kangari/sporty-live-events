package com.sporty.liveevents.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record EventStatusRequest(
    @NotBlank String eventId,
    @NotNull EventStatus status
) {}

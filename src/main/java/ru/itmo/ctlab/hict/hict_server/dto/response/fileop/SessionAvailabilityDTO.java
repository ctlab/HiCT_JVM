package ru.itmo.ctlab.hict.hict_server.dto.response.fileop;

import com.fasterxml.jackson.annotation.JsonInclude;

public record SessionAvailabilityDTO(boolean available, @JsonInclude(JsonInclude.Include.NON_EMPTY) String filename) {
}

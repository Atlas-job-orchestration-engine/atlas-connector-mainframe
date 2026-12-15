package com.example.jclcli.model;

public record ConsoleCommandResult(
        String lparId,
        String backendUsed,
        String command,
        String output
) {
}

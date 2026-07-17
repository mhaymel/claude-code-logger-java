package org.example;

import org.fusesource.jansi.AnsiConsole;
import picocli.CommandLine;
import picocli.CommandLine.Command;

import java.util.concurrent.Callable;

@Command(name = "claude-code-logger",
         description = "HTTP/HTTPS proxy logger for analyzing Claude Code traffic",
         version = Main.VERSION,
         subcommands = {StartCommand.class})
public class Main implements Callable<Integer> {

    static final String NAME = "claude-code-logger";
    static final String PURPOSE = "HTTP/HTTPS proxy logger for analyzing Claude Code traffic";
    static final String VERSION = "0.0.1";

    public static void main(String[] args) {
        AnsiConsole.systemInstall();
        try {
            int exitCode = new CommandLine(new Main()).execute(args);
            System.exit(exitCode);
        } finally {
            AnsiConsole.systemUninstall();
        }
    }

    @Override
    public Integer call() {
        new CommandLine(this).usage(System.out);
        return 0;
    }
}

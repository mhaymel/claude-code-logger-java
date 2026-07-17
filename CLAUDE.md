# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Input repositories

This project uses the following sibling repositories as input. Use relative paths from this workspace:

- `..\claude-code-logger`

Claude may read from these directories when answering questions or making changes that depend on their contents.

## requirements

this repo is a java port of the claude-code-logger. it should have the same features and functionalities as 
the claude-code-logger repo.

## Build & Run

```bash
# Build
./gradlew build

# Start the proxy (default: port 8000 → api.anthropic.com:443, chat-mode on)
./gradlew run --args="start"

# Start with options
./gradlew run --args="start --port 8000 --verbose --debug"

# Run tests
./gradlew test

# Run a single test class
./gradlew test --tests "org.example.MyTestClass"

# Run a single test method
./gradlew test --tests "org.example.MyTestClass.myTestMethod"

# Run the application
./gradlew run
```

On Windows use `gradlew.bat` instead of `./gradlew`.

## Project Structure

- **Group:** `org.example`, **Java** project managed by Gradle (Kotlin DSL)
- **Source root:** `src/main/java/org/example/`
- **Test root:** `src/test/java/org/example/`
- **Test framework:** JUnit Jupiter (JUnit 5), configured via `junit-bom:5.10.0`

Entry point is `org.example.Main`.

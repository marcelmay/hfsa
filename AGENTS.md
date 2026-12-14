# AGENTS.md

Guidelines for AI coding agents working in the **Hadoop FSImage Analyzer (HFSA)** repository (`de.m3y.hadoop.hdfs.hfsa:hfsa-parent`).

## Project Overview

HFSA is a multi-module Maven Java project (JDK 17+, Maven 3.10+) for fast, memory-conscious loading and analysis of Hadoop 2.x and 3.x HDFS FSImage files:

- **`lib` (`hfsa-lib`)**: Core library for loading and traversing FSImage files (`de.m3y.hadoop.hdfs.hfsa.core`) and formatting/bucketing utilities (`de.m3y.hadoop.hdfs.hfsa.util`). Derived from Apache Hadoop's `FSImageLoader`.
- **`tool` (`hfsa-tool`)**: Picocli CLI (`HdfsFSImageTool`) generating `txt`, `json`, and `csv` reports (`summary`, `smallfiles`/`sf`, `inode`/`i`, `path`/`p`, `userusage`/`uu`). Packaged as an executable distribution via `appassembler-maven-plugin` and `maven-assembly-plugin`.
- **`fsimage-generator` (`hfsa-fsimage-generator`)**: Shaded JAR utility (`FsImageGenerator`) using Hadoop `MiniDFSCluster` to generate synthetic FSImage files for testing and benchmarking. Excluded from Maven Central publishing.

## Build, Test, and Run Commands

Always prefer the Maven wrapper `./mvnw` (the enforcer plugin requires Maven >= 3.10 and Java >= 17).

- **Compile and run unit tests (fast)**:
  ```bash
  ./mvnw test
  ```
- **Run unit tests for a single module or test**:
  ```bash
  ./mvnw -pl lib test -Dtest=FsImageLoaderTest
  ./mvnw -pl tool test -Dtest=SummaryReportCommandTest#testMethod
  ```
- **Package without integration tests / JMH benchmarks**:
  ```bash
  ./mvnw package -DskipITs
  ```
- **Full build including integration tests & JMH benchmarks** (same as CI):
  ```bash
  ./mvnw --batch-mode -V --fail-at-end --errors install
  ```
  > Note: `verify` and `install` run Failsafe (`**/*IT.java`), which executes `lib/.../FSImageLoaderMicroBenchmarkIT` (JMH benchmarks writing to `lib/target/jmh-reports/`). Use `test` or `-DskipITs` during rapid iteration.
- **Run CLI tool locally after packaging**:
  ```bash
  tool/target/appassembler/bin/hfsa-tool tool/src/test/resources/fsi_small.img
  ```
- **Run FSImage generator**:
  ```bash
  java [-Ddfs.image.compress=true] -jar fsimage-generator/target/hfsa-fsimage-generator-<version>.jar
  ```

## Architecture & Key Details

### Core Library (`lib`)
- **`FsImageLoader`**: Reads protobuf FSImage sections via `FsImageLoader.Builder` (supports sequential and `.parallel()` loading). `PrimitiveArrayINodesRepository` stores raw protobuf `byte[]` sorted by inode ID alongside an ID lookup cache (`long[]`) to minimize heap footprint and deserialize `INode` lazily.
- **`FsImageData`**: Holds the `StringTable`, `INodesRepository`, and `Long2ObjectLinkedOpenHashMap<long[]>` (`dirMap`) from `fastutil` for directory traversal, path resolution, and permission/ACL decoding.
- **`FsVisitor`**: Visitor interface (`onFile`, `onDirectory`, `onSymLink`) executed via `FsVisitor.Builder` (sequential or `.parallel()`). Any `FsVisitor` implementation used with `.parallel()` **must be thread-safe** (use `LongAdder`, `ConcurrentHashMap`, etc.).

### CLI Tool (`tool`)
- **`HdfsFSImageTool`**: Picocli root command (`MainCommand` extends `BaseCommand`; defaults to `SummaryReportCommand`). Exposes package-private `static PrintStream out` / `err` and `protected static int run(String[] args)` for test output capture.
- **`AbstractReportCommand`**: Base class for subcommands providing `loadFsImage()`, `getCsvPrinter()`, and `createGsonBuilder()`.
- **`VersionProvider`**: Build version, timestamp, and SCM revision/branch are bytecode-injected during Maven's `process-classes` phase via `inject-maven-plugin` and `buildnumber-maven-plugin`. Running `HdfsFSImageToolTest#testVersion` without Maven's `process-classes` phase may fail if classes were not processed by Maven.

### Dependency Management
- Manage all dependency and plugin versions centrally in the root `pom.xml` (`<dependencyManagement>` / `<pluginManagement>`).
- `lib/pom.xml` intentionally excludes many transitive dependencies from `hadoop-hdfs`, `hadoop-hdfs-client`, and `hadoop-common` to avoid classpath bloat and conflicts. Preserve and verify exclusions when upgrading Hadoop or adding dependencies.

## Coding & Testing Conventions

- **Java version & warnings**: Targets Java 17 (`<release>17</release>`) with `-Xlint:all`, `<showWarnings>true</showWarnings>`, and `<showDeprecation>true</showDeprecation>`. Keep builds warning-free and compatible with both Java 17 and Java 21 (verified in `.github/workflows/ci.yml`).
- **Testing stack**: JUnit 4 (`org.junit.Test`, `@Before`) + AssertJ (`assertThat`, `assertThatExceptionOfType`). Unit tests match `**/*Test.java` (Surefire); integration tests and JMH benchmarks match `**/*IT.java` (Failsafe).
- **Test fixtures**: Binary FSImage fixtures live in `lib/src/test/resources/` (`fsi_small_h2x.img`, `fsi_small_h3_2.img`, `fsimage_d800_f210k*.img`) and `tool/src/test/resources/fsi_small.img`. Preserve compatibility with both Hadoop 2.x and 3.x FSImage formats.
- **Logging**: Use SLF4J (`LoggerFactory.getLogger(...)`).
- **Security & quality**: CodeQL runs `security-and-quality` queries on `master` and PRs (`.github/workflows/codeql.yml`).
- **License**: Apache 2.0. Retain existing ASF license headers on files derived from Apache Hadoop.

# Data I/O

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Spark](https://img.shields.io/badge/Spark-3.5.0%20%7C%204.1.0-blue)](#supported-spark-versions)
[![Scala](https://img.shields.io/badge/Scala-2.12%20%7C%202.13-red)](https://www.scala-lang.org/)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)][contributing]

Data I/O is an open source project that provides a flexible and scalable framework for data input and output operations in Spark applications. It offers a set of powerful tools and abstractions to simplify and streamline data processing pipelines.

## Features

- Easy-to-use API for defining data processors and transformations
- Seamless integration with popular data storage systems and formats
- Support for batch and streaming data processing
- Extensible architecture for custom data processors and pipelines
- Scalable and fault-tolerant processing using Apache Spark

## Supported Spark versions

Each Spark line is built and published separately, with its own Scala and Java versions. Published versions carry the line as a suffix, e.g. `1.2.0-spark4.1.0`.

| Spark | Scala  | Java | `SPARK_PROFILE` |
|-------|--------|------|-----------------|
| 3.5.0 | 2.12.15 | 8   | `3.5.0` (default) |
| 4.1.0 | 2.13.18 | 21  | `4.1.0` |

To build or test a line from source, select it with `SPARK_PROFILE` and use the matching JDK (the build fails early otherwise):

```bash
SPARK_PROFILE=4.1.0 JAVA_HOME=/path/to/jdk21 sbt clean test
```

Spark 4.1 on Java 21 needs Spark to be granted access to JDK internals. Tests in this repository are configured for it; in your own Spark jobs, pass the `--add-opens` flags listed in `testJavaOptions` of [`project/SparkProfile.scala`](project/SparkProfile.scala) to the driver and executors.

## Getting Started
To get started with Data I/O, please refer to the [documentation][gettingstarted] for installation instructions, usage examples, and API references.

## Documentation

Comprehensive documentation for Data I/O can be found at the [Data I/O documentation website][documentation]. The documentation provides detailed information on installation, usage, and configuration of the framework. It also includes examples and guides to help you get started with building data processing pipelines using Data I/O.

## Issues and Support
If you encounter any issues or require support, please create a new issue on the [GitHub repository][issues].

## Contribution
Contributions to Data I/O are welcome! To contribute, please follow the guidelines outlined in [our contribution guide][contributing].

## License
This project is licensed under the Apache License 2.0 license. See the [LICENSE][license] file for more information.

[gettingstarted]: https://amadeusitgroup.github.io/dataio-framework/getting-started.html
[documentation]: https://amadeusitgroup.github.io/dataio-framework/
[contributing]: CONTRIBUTING.md
[codeofconduct]: CODE_OF_CONDUCT.md
[license]: LICENSE
[repository]: https://github.com/AmadeusITGroup/dataio-framework
[issues]: https://github.com/AmadeusITGroup/dataio-framework/issues

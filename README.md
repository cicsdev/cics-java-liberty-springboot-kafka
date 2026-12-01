# cics-java-liberty-springboot-kafka
[![Build](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml/badge.svg)](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml)
[![License](https://img.shields.io/badge/License-EPL%202.0-green.svg)](https://www.eclipse.org/legal/epl-2.0/)

This sample demonstrates how to integrate Apache Kafka with IBM CICS using Spring Boot, deployed as a Web Application (WAR) to a CICS Liberty JVM server on z/OS.

The sample demonstrates consuming messages from Kafka topics asynchronously, processing each message within a CICS transaction context using `CICSTransactionRunnable`, and propagating security identity in Liberty.

## Versions

Select the branch for your target environment:

| Spring Boot | Branch | Min Java | Jakarta EE | Build Status |
|-------------|--------|----------|------------|--------------|
| 4.x | [springboot/v4](../../tree/springboot/v4) | 21 | EE 11 | [![Build](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml/badge.svg?branch=springboot%2Fv4)](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml) |
| 3.x | [springboot/v3](../../tree/springboot/v3) | 17 | EE 10 | [![Build](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml/badge.svg?branch=springboot%2Fv3)](https://github.com/cicsdev/cics-java-liberty-springboot-kafka/actions/workflows/build.yaml) |

All branches target CICS TS V6.1 or later.

## License
This project is licensed under [Eclipse Public License - v 2.0](LICENSE).

## Contributing

This sample is maintained by IBM CICS development. We welcome bug reports and feature requests via GitHub Issues. Contributions are welcome and reviewed on a case-by-case basis — please read the [contributing guidelines](https://github.com/cicsdev/.github/blob/main/CONTRIBUTING.md) before opening a pull request. For CICS product questions, contact IBM Support.

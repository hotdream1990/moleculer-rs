# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.3.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-mail-v0.3.1...moleculer-rs-mail-v0.3.2) - 2026-12-30

### Other

- update base64 to 0.23 (was 0.22)
- updated the following local packages: moleculer-rs-core

## [0.3.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-mail-v0.3.0...moleculer-rs-mail-v0.3.1) - 2026-12-26

### Added

- *(mail)* more than one recipient and a sender per message

### Fixed

- *(mail)* report refused credentials as retryable MAIL_AUTH and hide the password

### Other

- a changelog in every crate

## [0.3.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-mail-v0.2.0...moleculer-rs-mail-v0.3.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Added

- cc, bcc, extra headers and attachments

### Changed

- [**breaking**] `Mail` is `#[non_exhaustive]`: use `Mail::new` and the setters

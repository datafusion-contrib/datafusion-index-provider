# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0](https://github.com/datafusion-contrib/datafusion-index-provider/compare/v0.1.0...v0.2.0) - 2026-12-08

### Added

- [**breaking**] use filter-aware index statistics to order AND joins ([#48](https://github.com/datafusion-contrib/datafusion-index-provider/pull/48))
- tracing spans for index scan and fetch phases ([#20](https://github.com/datafusion-contrib/datafusion-index-provider/pull/20)) ([#44](https://github.com/datafusion-contrib/datafusion-index-provider/pull/44))
- expose operator metrics for EXPLAIN ANALYZE ([#34](https://github.com/datafusion-contrib/datafusion-index-provider/pull/34)) ([#42](https://github.com/datafusion-contrib/datafusion-index-provider/pull/42))

### Fixed

- coalesce parallel OR union before aggregation ([#33](https://github.com/datafusion-contrib/datafusion-index-provider/pull/33)) ([#40](https://github.com/datafusion-contrib/datafusion-index-provider/pull/40))
- example and fixtures reject operators their scan does not handle ([#32](https://github.com/datafusion-contrib/datafusion-index-provider/pull/32)) ([#43](https://github.com/datafusion-contrib/datafusion-index-provider/pull/43))
- test indexes only claim operators their scan handles ([#24](https://github.com/datafusion-contrib/datafusion-index-provider/pull/24)) ([#39](https://github.com/datafusion-contrib/datafusion-index-provider/pull/39))
- validate index and fetcher schemas ([#22](https://github.com/datafusion-contrib/datafusion-index-provider/pull/22)) ([#37](https://github.com/datafusion-contrib/datafusion-index-provider/pull/37))
- stop SequentialUnionExec from advertising an output ordering ([#31](https://github.com/datafusion-contrib/datafusion-index-provider/pull/31)) ([#36](https://github.com/datafusion-contrib/datafusion-index-provider/pull/36))
- apply projection in index scans
- apply remaining filters after index scans
- only push down filters fully answerable by indexes
- don't pushdown limit to `and` arms

### Other

- publish GitHub releases directly instead of as drafts ([#49](https://github.com/datafusion-contrib/datafusion-index-provider/pull/49))
- set up release-plz for releases ([#46](https://github.com/datafusion-contrib/datafusion-index-provider/pull/46))
- *(deps)* [**breaking**] bump datafusion to 56.0.0 ([#45](https://github.com/datafusion-contrib/datafusion-index-provider/pull/45))
- guarantee Sequential mode stays single-threaded and deterministic ([#30](https://github.com/datafusion-contrib/datafusion-index-provider/pull/30)) ([#38](https://github.com/datafusion-contrib/datafusion-index-provider/pull/38))
- *(deps)* update parking_lot requirement ([#29](https://github.com/datafusion-contrib/datafusion-index-provider/pull/29))
- *(deps)* bump actions/checkout from 6 to 7 ([#27](https://github.com/datafusion-contrib/datafusion-index-provider/pull/27))
- After upgrade datafusion dependencies ([#25](https://github.com/datafusion-contrib/datafusion-index-provider/pull/25))
- satisfy clippy assert_is_empty lint
- observe fetch count before `GlobalLimitExec`
- add limit optimization on `or` in some cases
- add various tests with `LIMIT` instruction
- upgrade dependencies
- drop unused_async allow, make test setup helpers sync
- migrate integration tests to sqllogictest
- enable clippy pedantic and bump nix flake
- bump DataFusion to 54.0.0 ([#12](https://github.com/datafusion-contrib/datafusion-index-provider/pull/12))

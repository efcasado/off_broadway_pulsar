# Changelog

## [3.0.2](https://github.com/efcasado/off_broadway_pulsar/compare/v3.0.1...v3.0.2) (2027-01-02)


### Dependencies

* **ci:** bump jdx/mise-action from 5.7.1 to 5.8.0 ([#148](https://github.com/efcasado/off_broadway_pulsar/issues/148)) ([e84fd1a](https://github.com/efcasado/off_broadway_pulsar/commit/e84fd1ab9037f4fc1aeeaa90a9083df87c727afe))


### Code Refactoring

* validate options once and simplify the producer ([#146](https://github.com/efcasado/off_broadway_pulsar/issues/146)) ([fd6f2ac](https://github.com/efcasado/off_broadway_pulsar/commit/fd6f2ac9fcf5c21793a748fae291d049478220a8))

## [3.0.1](https://github.com/efcasado/off_broadway_pulsar/compare/v3.0.0...v3.0.1) (2026-12-30)


### Bug Fixes

* flush acknowledgements when the pipeline shuts down ([#142](https://github.com/efcasado/off_broadway_pulsar/issues/142)) ([7a92688](https://github.com/efcasado/off_broadway_pulsar/commit/7a92688fb9c192a94281de711fa45376292984b6))


### Dependencies

* bump pulsar from 4.0.0 to 4.1.0 ([#136](https://github.com/efcasado/off_broadway_pulsar/issues/136)) ([be7757b](https://github.com/efcasado/off_broadway_pulsar/commit/be7757b58b9ff2ef823ceefe32c9165d6c82eb2c))
* **ci:** bump dorny/test-reporter from 3.3.1 to 3.3.3 ([#139](https://github.com/efcasado/off_broadway_pulsar/issues/139)) ([f10ca48](https://github.com/efcasado/off_broadway_pulsar/commit/f10ca48a6d4495d5ac1a7d740d7a4a89e96b05c4))
* **ci:** bump jdx/mise-action from 5.6.0 to 5.6.2 ([#137](https://github.com/efcasado/off_broadway_pulsar/issues/137)) ([2c223a0](https://github.com/efcasado/off_broadway_pulsar/commit/2c223a0b9d6bd7ad6059564bcaf8d4fdcb1a1c8d))
* **ci:** bump jdx/mise-action from 5.6.2 to 5.7.0 ([#138](https://github.com/efcasado/off_broadway_pulsar/issues/138)) ([a302f25](https://github.com/efcasado/off_broadway_pulsar/commit/a302f25e401121c436d2bf887822c70728b18f70))
* **ci:** bump jdx/mise-action from 5.7.0 to 5.7.1 ([#141](https://github.com/efcasado/off_broadway_pulsar/issues/141)) ([12c25e4](https://github.com/efcasado/off_broadway_pulsar/commit/12c25e48259d8d8e2f32a50f25f867eda9b3dc2c))
* **docker:** bump apachepulsar/pulsar from 5.0.1 to 5.0.2 ([#140](https://github.com/efcasado/off_broadway_pulsar/issues/140)) ([3f13ee5](https://github.com/efcasado/off_broadway_pulsar/commit/3f13ee5d3b22adf88fe544902f1bda35532f479e))


### Documentation

* add architecture, contributing and agent guides ([#145](https://github.com/efcasado/off_broadway_pulsar/issues/145)) ([89841c8](https://github.com/efcasado/off_broadway_pulsar/commit/89841c8969a4e407198d249f02d5ea467ae08996))
* rewrite the README as a quick reference ([#143](https://github.com/efcasado/off_broadway_pulsar/issues/143)) ([e6e58f7](https://github.com/efcasado/off_broadway_pulsar/commit/e6e58f7faf75fd293c3208c26b65beeb37e61e1d))


### Tests

* run the suite against a Pulsar that is already running ([#144](https://github.com/efcasado/off_broadway_pulsar/issues/144)) ([6459d5d](https://github.com/efcasado/off_broadway_pulsar/commit/6459d5d2b60a8116a17895cdd8f6603a02e5ab15))
* use Pulsar message IDs in acknowledger tests ([#133](https://github.com/efcasado/off_broadway_pulsar/issues/133)) ([e163b1e](https://github.com/efcasado/off_broadway_pulsar/commit/e163b1e93b0a781770b699730d19061f63fa43be))

## [3.0.0](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.5...v3.0.0) (2026-12-12)


### ⚠ BREAKING CHANGES

* move to pulsar-elixir 4.0 ([#125](https://github.com/efcasado/off_broadway_pulsar/issues/125))

### Features

* move to pulsar-elixir 4.0 ([#125](https://github.com/efcasado/off_broadway_pulsar/issues/125)) ([f87d020](https://github.com/efcasado/off_broadway_pulsar/commit/f87d0200ae425eb95ff3974512fa3d48126ef682))


### Dependencies

* **ci:** bump dorny/test-reporter from 3.2.0 to 3.3.1 ([#130](https://github.com/efcasado/off_broadway_pulsar/issues/130)) ([0954f0d](https://github.com/efcasado/off_broadway_pulsar/commit/0954f0d59bba68e2ab4f8896fd9d5b3b28b56cdc))
* **ci:** bump jdx/mise-action from 5.4.0 to 5.5.0 ([#129](https://github.com/efcasado/off_broadway_pulsar/issues/129)) ([e4695f8](https://github.com/efcasado/off_broadway_pulsar/commit/e4695f86b293aa04b52e5c91f297021dec3991ab))
* **ci:** bump jdx/mise-action from 5.5.0 to 5.6.0 ([#132](https://github.com/efcasado/off_broadway_pulsar/issues/132)) ([5f3e908](https://github.com/efcasado/off_broadway_pulsar/commit/5f3e9080562bfaa3d4de35d014da54581ecebd59))

## [2.0.5](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.4...v2.0.5) (2026-12-04)


### Dependencies

* bump dialyxir from 1.4.8 to 1.4.9 ([#118](https://github.com/efcasado/off_broadway_pulsar/issues/118)) ([a1a0b1d](https://github.com/efcasado/off_broadway_pulsar/commit/a1a0b1d5f46fd90c9ae828889c95fe0542cd55a6))
* bump ex_doc from 0.40.4 to 0.40.5 ([#122](https://github.com/efcasado/off_broadway_pulsar/issues/122)) ([e538eda](https://github.com/efcasado/off_broadway_pulsar/commit/e538edaf8e856f683b73f96a27dac7cadda157d3))
* bump pulsar from 3.3.0 to 3.3.1 ([#127](https://github.com/efcasado/off_broadway_pulsar/issues/127)) ([3bda925](https://github.com/efcasado/off_broadway_pulsar/commit/3bda925486827534a1a0b223f1c010a5c09faa0e))
* **ci:** bump jdx/mise-action from 5.2.10 to 5.3.0 ([#124](https://github.com/efcasado/off_broadway_pulsar/issues/124)) ([d86cf84](https://github.com/efcasado/off_broadway_pulsar/commit/d86cf8492958a92eab31ec7e2e00d9e44f9dd3cd))
* **ci:** bump jdx/mise-action from 5.2.7 to 5.2.8 ([#119](https://github.com/efcasado/off_broadway_pulsar/issues/119)) ([f2d3438](https://github.com/efcasado/off_broadway_pulsar/commit/f2d3438ab239e85a937bdf76eab825ce807c2b31))
* **ci:** bump jdx/mise-action from 5.2.8 to 5.2.9 ([#121](https://github.com/efcasado/off_broadway_pulsar/issues/121)) ([38672e5](https://github.com/efcasado/off_broadway_pulsar/commit/38672e5f2435177204793d2f75a93c4072b91a38))
* **ci:** bump jdx/mise-action from 5.2.9 to 5.2.10 ([#123](https://github.com/efcasado/off_broadway_pulsar/issues/123)) ([3434665](https://github.com/efcasado/off_broadway_pulsar/commit/34346659f4819d7edb286022213242755730c7a2))
* **ci:** bump jdx/mise-action from 5.3.0 to 5.4.0 ([#128](https://github.com/efcasado/off_broadway_pulsar/issues/128)) ([4595d88](https://github.com/efcasado/off_broadway_pulsar/commit/4595d88adf37dc9ba0f111d31b08ff74df277d58))


### Tests

* accept both stale-worker acknowledgement warnings ([#126](https://github.com/efcasado/off_broadway_pulsar/issues/126)) ([670fb52](https://github.com/efcasado/off_broadway_pulsar/commit/670fb522fdcba634cd49c0194d109a57bf9ca5f0))

## [2.0.4](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.3...v2.0.4) (2026-11-10)


### Dependencies

* bump broadway from 1.3.0 to 1.3.1 ([#116](https://github.com/efcasado/off_broadway_pulsar/issues/116)) ([ae5ab61](https://github.com/efcasado/off_broadway_pulsar/commit/ae5ab614913729b272372b3e9ae41e162e792792))
* bump pulsar from 3.2.0 to 3.3.0 ([#115](https://github.com/efcasado/off_broadway_pulsar/issues/115)) ([a0fed40](https://github.com/efcasado/off_broadway_pulsar/commit/a0fed4011d1c4fd8e5fa95a8669b1cfa51889ef2))
* **ci:** bump dorny/test-reporter from 3.0.0 to 3.2.0 ([#101](https://github.com/efcasado/off_broadway_pulsar/issues/101)) ([13d3c9f](https://github.com/efcasado/off_broadway_pulsar/commit/13d3c9f94b10dae5116e684845a336e24886c10f))
* **ci:** bump jdx/mise-action from 4.3.0 to 5.0.1 ([#100](https://github.com/efcasado/off_broadway_pulsar/issues/100)) ([ed1fa40](https://github.com/efcasado/off_broadway_pulsar/commit/ed1fa408609c2dbb4e15fd674af9f709574e9c59))
* **ci:** bump jdx/mise-action from 5.0.1 to 5.2.1 ([#107](https://github.com/efcasado/off_broadway_pulsar/issues/107)) ([954b41b](https://github.com/efcasado/off_broadway_pulsar/commit/954b41b73210806650695425bc3c42719642b949))
* **ci:** bump jdx/mise-action from 5.2.1 to 5.2.3 ([#109](https://github.com/efcasado/off_broadway_pulsar/issues/109)) ([0b0ba1b](https://github.com/efcasado/off_broadway_pulsar/commit/0b0ba1beeaa7474678a61d0992a5dbcebc7b3e4a))
* **ci:** bump jdx/mise-action from 5.2.3 to 5.2.4 ([#111](https://github.com/efcasado/off_broadway_pulsar/issues/111)) ([2e347eb](https://github.com/efcasado/off_broadway_pulsar/commit/2e347eb359e6b002dc39c649db279ae49fa6c4a2))
* **ci:** bump jdx/mise-action from 5.2.4 to 5.2.5 ([#112](https://github.com/efcasado/off_broadway_pulsar/issues/112)) ([beeace4](https://github.com/efcasado/off_broadway_pulsar/commit/beeace425a52bbf77489b8ac6af148f4f54553e9))
* **ci:** bump jdx/mise-action from 5.2.5 to 5.2.6 ([#113](https://github.com/efcasado/off_broadway_pulsar/issues/113)) ([bda40ce](https://github.com/efcasado/off_broadway_pulsar/commit/bda40cee76c34e9f4c556d5128d2d2e9377eb477))
* **ci:** bump jdx/mise-action from 5.2.6 to 5.2.7 ([#117](https://github.com/efcasado/off_broadway_pulsar/issues/117)) ([1351443](https://github.com/efcasado/off_broadway_pulsar/commit/13514438d048892bd8bf15779bb65fb2fcabf1d8))
* **docker:** bump apachepulsar/pulsar from 4.2.4 to 5.0.0 ([#104](https://github.com/efcasado/off_broadway_pulsar/issues/104)) ([39d6912](https://github.com/efcasado/off_broadway_pulsar/commit/39d6912bcd5e0279ff2e458e8d04b348db86020f))
* **docker:** bump apachepulsar/pulsar from 5.0.0 to 5.0.1 ([#110](https://github.com/efcasado/off_broadway_pulsar/issues/110)) ([308f1e7](https://github.com/efcasado/off_broadway_pulsar/commit/308f1e7a31216a4cdd8f4e9a1e84ea2adf7bfd33))

## [2.0.3](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.2...v2.0.3) (2026-09-22)


### Dependencies

* bump dialyxir from 1.4.7 to 1.4.8 ([#96](https://github.com/efcasado/off_broadway_pulsar/issues/96)) ([c18cd68](https://github.com/efcasado/off_broadway_pulsar/commit/c18cd6814fb8206617c5a36f823140cf6feca7cc))
* bump pulsar from 3.1.1 to 3.2.0 ([#98](https://github.com/efcasado/off_broadway_pulsar/issues/98)) ([d07f9d6](https://github.com/efcasado/off_broadway_pulsar/commit/d07f9d610ef62aa16387be0bc66cf379b770d00e))

## [2.0.2](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.1...v2.0.2) (2026-09-07)


### Dependencies

* bump ex_doc from 0.40.3 to 0.40.4 ([#94](https://github.com/efcasado/off_broadway_pulsar/issues/94)) ([5a2382c](https://github.com/efcasado/off_broadway_pulsar/commit/5a2382c48f7a913fb33fda7b34996b1ac2d74608))
* bump pulsar from 3.1.0 to 3.1.1 ([#93](https://github.com/efcasado/off_broadway_pulsar/issues/93)) ([3d82622](https://github.com/efcasado/off_broadway_pulsar/commit/3d826222e1906b878b87e95a252b70930b994285))

## [2.0.1](https://github.com/efcasado/off_broadway_pulsar/compare/v2.0.0...v2.0.1) (2026-09-01)


### Dependencies

* bump pulsar from 3.0.1 to 3.1.0 ([#92](https://github.com/efcasado/off_broadway_pulsar/issues/92)) ([165bdf0](https://github.com/efcasado/off_broadway_pulsar/commit/165bdf0e1844813f10fc01f75a419403d654258b))
* **ci:** bump jdx/mise-action from 4.2.5 to 4.3.0 ([#90](https://github.com/efcasado/off_broadway_pulsar/issues/90)) ([745e54f](https://github.com/efcasado/off_broadway_pulsar/commit/745e54ffc67ac70603a431c5255dbd8e72fcbe06))

## [2.0.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.5.1...v2.0.0) (2026-08-16)


### ⚠ BREAKING CHANGES

* reworked option handling ([#86](https://github.com/efcasado/off_broadway_pulsar/issues/86))
* upgrade to pulsar-elixir 3.x ([#79](https://github.com/efcasado/off_broadway_pulsar/issues/79))

### Features

* stop asking for messages while draining ([98fc392](https://github.com/efcasado/off_broadway_pulsar/commit/98fc3925935ab2945beb43704da30212914d41da))
* upgrade to pulsar-elixir 3.x ([#79](https://github.com/efcasado/off_broadway_pulsar/issues/79)) ([10c0a34](https://github.com/efcasado/off_broadway_pulsar/commit/10c0a345b8b3b9ad10aab465a167e6a8f4060c69))


### Bug Fixes

* do not crash the stage on an unexpected message ([bc87cd9](https://github.com/efcasado/off_broadway_pulsar/commit/bc87cd96054c07df5826250093fd78479e4eac1d))
* survive loss of a consumer worker ([#88](https://github.com/efcasado/off_broadway_pulsar/issues/88)) ([4ba8a8f](https://github.com/efcasado/off_broadway_pulsar/commit/4ba8a8f00fd868e1ee33fee58bb161af179b3863))
* tie consumer lifetime to the stage ([#81](https://github.com/efcasado/off_broadway_pulsar/issues/81)) ([eb93b72](https://github.com/efcasado/off_broadway_pulsar/commit/eb93b72fa03c36c21175727dccfc45dce0102c96))


### Performance Improvements

* use a queue for the producer message buffer ([47e9ea6](https://github.com/efcasado/off_broadway_pulsar/commit/47e9ea641ad225d8e56aea8146a1b9632b01df3b))


### Dependencies

* bump styler from 1.11.0 to 1.12.1 ([#74](https://github.com/efcasado/off_broadway_pulsar/issues/74)) ([67381b4](https://github.com/efcasado/off_broadway_pulsar/commit/67381b427a918449d1597b18ad770a24cecdb186))
* bump styler from 1.12.1 to 1.12.2 ([#76](https://github.com/efcasado/off_broadway_pulsar/issues/76)) ([d5f0ed7](https://github.com/efcasado/off_broadway_pulsar/commit/d5f0ed73268a8ad5db60b62dae452556ea16fd66))
* **ci:** bump jdx/mise-action from 4 to 4.2.3 ([#77](https://github.com/efcasado/off_broadway_pulsar/issues/77)) ([6ae4ff7](https://github.com/efcasado/off_broadway_pulsar/commit/6ae4ff7a4c357aad375c0697a8e1f4fe57610415))
* **ci:** bump jdx/mise-action from 4.2.3 to 4.2.4 ([#78](https://github.com/efcasado/off_broadway_pulsar/issues/78)) ([38488bc](https://github.com/efcasado/off_broadway_pulsar/commit/38488bc66aa0599a77f90724e76ecfd59709dbca))
* **ci:** bump jdx/mise-action from 4.2.4 to 4.2.5 ([#85](https://github.com/efcasado/off_broadway_pulsar/issues/85)) ([103685b](https://github.com/efcasado/off_broadway_pulsar/commit/103685b79bdb86f0b22f621a07e7c2b29b75b80d))
* **docker:** bump apachepulsar/pulsar from 4.0.2 to 4.2.4 ([#84](https://github.com/efcasado/off_broadway_pulsar/issues/84)) ([6543060](https://github.com/efcasado/off_broadway_pulsar/commit/65430608ccfe002fb51023f65079e341f72027c6))


### Documentation

* add 1.x to 2.x upgrade guidelines ([463e928](https://github.com/efcasado/off_broadway_pulsar/commit/463e928d449d811d5724b41e26e84e283d32cc46))
* extend docs about manual flow control ([#87](https://github.com/efcasado/off_broadway_pulsar/issues/87)) ([4a367d2](https://github.com/efcasado/off_broadway_pulsar/commit/4a367d258bb683cda12ba0abce10c76cddc255fc))
* publish the changelog with the generated docs ([ae95286](https://github.com/efcasado/off_broadway_pulsar/commit/ae95286578642ddb63ec0e5f82e4923807ee6c4b))


### Code Refactoring

* reworked option handling ([#86](https://github.com/efcasado/off_broadway_pulsar/issues/86)) ([1de8748](https://github.com/efcasado/off_broadway_pulsar/commit/1de8748dd7f1fea422b065f502bc0cfac0ce1bf0))
* validate option in prepare_for_start/2 ([5fdd033](https://github.com/efcasado/off_broadway_pulsar/commit/5fdd03333d0b2128558bc42aef626679b816ac19))


### Tests

* add batch-index ack test ([99ca6a3](https://github.com/efcasado/off_broadway_pulsar/commit/99ca6a3fd620dcd5aea6c0223247048bf0f4b07b))


### Continuous Integration

* configure dependabot to bump docker-compose deps ([7a2b532](https://github.com/efcasado/off_broadway_pulsar/commit/7a2b5326331474591a56f32dcd02dc1abce43de4))


### Miscellaneous Chores

* add configuration section to readme file ([c98dc47](https://github.com/efcasado/off_broadway_pulsar/commit/c98dc478aaae0e39855aeb4c23a89e6bf2ee0ed4))
* **examples:** add atproto e2e example ([#82](https://github.com/efcasado/off_broadway_pulsar/issues/82)) ([4c5842a](https://github.com/efcasado/off_broadway_pulsar/commit/4c5842aa87719f701ab6a7c271463f9951b1fb2a))

## [1.5.1](https://github.com/efcasado/off_broadway_pulsar/compare/v1.5.0...v1.5.1) (2026-07-20)


### Dependencies

* bump pulsar from 2.11.0 to 2.11.1 ([#72](https://github.com/efcasado/off_broadway_pulsar/issues/72)) ([3a1a017](https://github.com/efcasado/off_broadway_pulsar/commit/3a1a017faa878cc1c8587d21aa66a4d18f535cf8))

## [1.5.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.4.0...v1.5.0) (2026-07-19)


### Features

* failover active state change callback ([#70](https://github.com/efcasado/off_broadway_pulsar/issues/70)) ([fcba675](https://github.com/efcasado/off_broadway_pulsar/commit/fcba67544517bf78a327eb71f2dfc6dc8d031e76))


### Dependencies

* bump pulsar from 2.10.1 to 2.11.0 ([#69](https://github.com/efcasado/off_broadway_pulsar/issues/69)) ([03b6e8a](https://github.com/efcasado/off_broadway_pulsar/commit/03b6e8afc13686a77848643df67289f920a6771d))
* bump pulsar from 2.9.0 to 2.10.1 ([#67](https://github.com/efcasado/off_broadway_pulsar/issues/67)) ([26e99ed](https://github.com/efcasado/off_broadway_pulsar/commit/26e99ed2d8963ad147e819353e39764878b8494e))
* **ci:** bump actions/cache from 5 to 6 ([#68](https://github.com/efcasado/off_broadway_pulsar/issues/68)) ([8e3f33d](https://github.com/efcasado/off_broadway_pulsar/commit/8e3f33d91423cd21302b828e8183df0106748e23))
* **ci:** bump actions/checkout from 6 to 7 ([#65](https://github.com/efcasado/off_broadway_pulsar/issues/65)) ([85e5949](https://github.com/efcasado/off_broadway_pulsar/commit/85e59491e1c1334b0910991c6007f9aa2bd4847e))

## [1.4.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.11...v1.4.0) (2026-06-06)


### Features

* **pulsar:** partition auto-discovery ([54fb1b3](https://github.com/efcasado/off_broadway_pulsar/commit/54fb1b37036f0b37c07f92a7bf0cc0efacd76373))


### Bug Fixes

* permit tracking is off for partitioned topics ([9b297ad](https://github.com/efcasado/off_broadway_pulsar/commit/9b297adcae43bcceb9d567104f067125e465cd31))


### Dependencies

* bump erlang and elixir versions to 29 and 1.20 ([#63](https://github.com/efcasado/off_broadway_pulsar/issues/63)) ([ca4ad2c](https://github.com/efcasado/off_broadway_pulsar/commit/ca4ad2cd514ecf81a28e6baf25db745e9968b427))
* bump pulsar from 2.8.17 to 2.9.0 ([070859f](https://github.com/efcasado/off_broadway_pulsar/commit/070859fdbaa893efb885e4b7ce7220ffc608d40d))
* **ci:** bump actions/cache from 4 to 5 ([#61](https://github.com/efcasado/off_broadway_pulsar/issues/61)) ([7ca760f](https://github.com/efcasado/off_broadway_pulsar/commit/7ca760f7b1e35c4ec327f19f85fc73087cb8c84f))
* **ci:** bump actions/checkout from 4 to 6 ([#58](https://github.com/efcasado/off_broadway_pulsar/issues/58)) ([ff23dd2](https://github.com/efcasado/off_broadway_pulsar/commit/ff23dd20e4e270d6b86cac3739d89a2e5ef9bb9d))
* **ci:** bump dorny/test-reporter from 2.2.0 to 3.0.0 ([#59](https://github.com/efcasado/off_broadway_pulsar/issues/59)) ([fa55abd](https://github.com/efcasado/off_broadway_pulsar/commit/fa55abd4a42b377cf27a076ceec57df631221327))
* **ci:** bump jdx/mise-action from 2 to 4 ([#62](https://github.com/efcasado/off_broadway_pulsar/issues/62)) ([63eb14d](https://github.com/efcasado/off_broadway_pulsar/commit/63eb14d852d655e7d7617d090a49fce5db5e1b85))


### Continuous Integration

* bump version in readme on new release ([#56](https://github.com/efcasado/off_broadway_pulsar/issues/56)) ([3e98430](https://github.com/efcasado/off_broadway_pulsar/commit/3e9843077e0944de0e453d04cf3b509f5dfa0047))
* configure dependabot to bump gha dependencies ([#57](https://github.com/efcasado/off_broadway_pulsar/issues/57)) ([c44afb7](https://github.com/efcasado/off_broadway_pulsar/commit/c44afb7f3628c4f10e5c086ce1b30325d6168e9e))
* migrate releases to release-please ([#54](https://github.com/efcasado/off_broadway_pulsar/issues/54)) ([8b28f9a](https://github.com/efcasado/off_broadway_pulsar/commit/8b28f9a8b146f5f9cfce96eaafa76364db5ae92c))

## [1.3.11](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.10...v1.3.11) (2026-06-05)

## [1.3.10](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.9...v1.3.10) (2026-05-23)

## [1.3.9](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.8...v1.3.9) (2026-05-21)

## [1.3.8](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.7...v1.3.8) (2026-05-21)

## [1.3.7](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.6...v1.3.7) (2026-05-21)

## [1.3.6](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.5...v1.3.6) (2026-05-08)

### Bug Fixes

* inherit default callbacks for pulsar consumer ([#48](https://github.com/efcasado/off_broadway_pulsar/issues/48)) ([1b1e4fb](https://github.com/efcasado/off_broadway_pulsar/commit/1b1e4fbca37d789a9e525b105792e5177a72d767))

## [1.3.5](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.4...v1.3.5) (2026-03-22)

## [1.3.4](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.3...v1.3.4) (2026-03-10)

## [1.3.3](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.2...v1.3.3) (2026-03-05)

## [1.3.2](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.1...v1.3.2) (2026-03-04)

## [1.3.1](https://github.com/efcasado/off_broadway_pulsar/compare/v1.3.0...v1.3.1) (2026-02-28)

## [1.3.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.11...v1.3.0) (2026-02-27)

### Features

* add support for multi-topic producers ([#39](https://github.com/efcasado/off_broadway_pulsar/issues/39)) ([7e37e29](https://github.com/efcasado/off_broadway_pulsar/commit/7e37e29ac2a46229b3f7697ce9e851a9f4499924))

## [1.2.11](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.10...v1.2.11) (2026-02-27)

## [1.2.10](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.9...v1.2.10) (2026-02-20)

## [1.2.9](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.8...v1.2.9) (2026-02-04)

## [1.2.8](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.7...v1.2.8) (2026-02-03)

## [1.2.7](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.6...v1.2.7) (2026-01-29)

## [1.2.6](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.5...v1.2.6) (2026-01-22)

## [1.2.5](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.4...v1.2.5) (2026-01-22)

## [1.2.4](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.3...v1.2.4) (2026-01-09)

## [1.2.3](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.2...v1.2.3) (2025-12-27)

## [1.2.2](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.1...v1.2.2) (2025-12-18)

## [1.2.1](https://github.com/efcasado/off_broadway_pulsar/compare/v1.2.0...v1.2.1) (2025-12-15)

### Bug Fixes

* missing chunking-related options ([296d462](https://github.com/efcasado/off_broadway_pulsar/commit/296d46210901f3ca6d4acb8095fb21c9184d968c))
* missing compaction-related settings ([8868e05](https://github.com/efcasado/off_broadway_pulsar/commit/8868e053f759af62ce127cddf6251dd7e173ea12))

## [1.2.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.1.0...v1.2.0) (2025-12-14)

### Features

* add support for message chunking ([29facd1](https://github.com/efcasado/off_broadway_pulsar/commit/29facd1433884223cc0f481c6cb7cfabbe0b9f87))

## [1.1.0](https://github.com/efcasado/off_broadway_pulsar/compare/v1.0.4...v1.1.0) (2025-12-06)

### Features

* support pulsar-elixir multi-client architecture ([93ba3fc](https://github.com/efcasado/off_broadway_pulsar/commit/93ba3fc87b97c6b89d5197764485d744e71ff5a5))

## [1.0.4](https://github.com/efcasado/off_broadway_pulsar/compare/v1.0.3...v1.0.4) (2025-12-05)

## [1.0.3](https://github.com/efcasado/off_broadway_pulsar/compare/v1.0.2...v1.0.3) (2025-12-05)

## [1.0.2](https://github.com/efcasado/off_broadway_pulsar/compare/v1.0.1...v1.0.2) (2025-12-05)

## [1.0.1](https://github.com/efcasado/off_broadway_pulsar/compare/v1.0.0...v1.0.1) (2025-12-05)

## 1.0.0 (2025-12-05)

### Features

* optional pulsar connection ([0ebb96b](https://github.com/efcasado/off_broadway_pulsar/commit/0ebb96b6776b031a0992e9ebd656b06d224e3e87))
* producer concurrency ([d430692](https://github.com/efcasado/off_broadway_pulsar/commit/d430692a76729618ed41df881d2eb875a1f7203c))
* support all pulsar-elixir options ([454d20e](https://github.com/efcasado/off_broadway_pulsar/commit/454d20e5d75bd409ae3c8da8eb46837ae38bff7f))

### Bug Fixes

* align demand handling with pulsar native flow control ([f9ba1de](https://github.com/efcasado/off_broadway_pulsar/commit/f9ba1defb2306a02cfb6aa7742198bbc6ffcd27e))
* back pressure bug ([40faa92](https://github.com/efcasado/off_broadway_pulsar/commit/40faa9257a3e3c050f2a47585ef6165b34c42454))
* batched acknowledgements ([a2a094e](https://github.com/efcasado/off_broadway_pulsar/commit/a2a094e880092d130f7057278fcb99320a036bb2))
* dispatch message when pipeline waiting for demand ([0484272](https://github.com/efcasado/off_broadway_pulsar/commit/0484272a0c79059bbe351a74d50321ec09526cf3))
* dispatch messages in order ([d805b98](https://github.com/efcasado/off_broadway_pulsar/commit/d805b9827248b1aa301dac759b1f4e6d746fa922))
* do not ignore startup delay and jitter ([10097ec](https://github.com/efcasado/off_broadway_pulsar/commit/10097ec31ee4828ca61185d2260c33cbbdcddcaf))
* do not start pulsar app automatically ([ffb8c22](https://github.com/efcasado/off_broadway_pulsar/commit/ffb8c222c9dc1cbba3178cb5cf12013e53555c7a))
* dynamic pulsar consumer process ([a632b1e](https://github.com/efcasado/off_broadway_pulsar/commit/a632b1e7f35ee61ee4a577cb4c25ac8b009ddbcb))
* only dispatch messages based on demand ([81d34e9](https://github.com/efcasado/off_broadway_pulsar/commit/81d34e92f1f165783319df13ae719be4e0525dfa))
* pipeline stops on consumer restart ([42e0324](https://github.com/efcasado/off_broadway_pulsar/commit/42e03244280dd86c4c5f4e17cc2f43e96989c374))
* stale consumer when using DLQ policy ([da89a9d](https://github.com/efcasado/off_broadway_pulsar/commit/da89a9da31ae0b0afc5c5f4dd42a8fafd3641fe4))
* wrong function clause in consumer ([f2e1625](https://github.com/efcasado/off_broadway_pulsar/commit/f2e1625fba1ebb234a02d70e97a0f719adc5cad5))

# Changelog

## [0.1.62](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.61...v0.1.62) (2027-01-01)


### Bug Fixes

* **deps:** Update dependency pyarrow to v26.0.1 [SECURITY] ([#442](https://github.com/cloudquery/plugin-sdk-python/issues/442)) ([8c3a1b3](https://github.com/cloudquery/plugin-sdk-python/commit/8c3a1b34021b5b8a133adbb04bfee37b301fa098))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.13.10 ([#440](https://github.com/cloudquery/plugin-sdk-python/issues/440)) ([8b66c6d](https://github.com/cloudquery/plugin-sdk-python/commit/8b66c6d382f25fa01ad56378e1850451333b0545))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.14.0 ([#444](https://github.com/cloudquery/plugin-sdk-python/issues/444)) ([8bbbbdf](https://github.com/cloudquery/plugin-sdk-python/commit/8bbbbdf30ca04e14e20c01d5fa84ff3065b465a9))
* Pass plain values to Arrow for list columns ([#438](https://github.com/cloudquery/plugin-sdk-python/issues/438)) ([b7b610e](https://github.com/cloudquery/plugin-sdk-python/commit/b7b610edde5fadc38ed87f7b4762cc9f614edb64))

## [0.1.61](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.60...v0.1.61) (2026-11-03)


### Bug Fixes

* Bump Pygments and setuptools to patched versions ([#434](https://github.com/cloudquery/plugin-sdk-python/issues/434)) ([dee6e3a](https://github.com/cloudquery/plugin-sdk-python/commit/dee6e3ac89a595e6ca4ee953b5dae227dd207914))
* **deps:** Update dependency setuptools to v84 [SECURITY] ([#433](https://github.com/cloudquery/plugin-sdk-python/issues/433)) ([a51a5b8](https://github.com/cloudquery/plugin-sdk-python/commit/a51a5b83f2c1099f6a633e97e732eda37ead03e6))

## [0.1.60](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.59...v0.1.60) (2026-11-03)


### Bug Fixes

* **deps:** Update dependency setuptools to v84 [SECURITY] ([#429](https://github.com/cloudquery/plugin-sdk-python/issues/429)) ([f3a64a0](https://github.com/cloudquery/plugin-sdk-python/commit/f3a64a013f3629628ed5f01fd11fbd3af3bbc15d))

## [0.1.59](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.58...v0.1.59) (2026-11-03)


### Bug Fixes

* Exit 0 on SIGTERM while serving ([#430](https://github.com/cloudquery/plugin-sdk-python/issues/430)) ([b733e64](https://github.com/cloudquery/plugin-sdk-python/commit/b733e641aaebf3792ee028d495005efb71910bcf))

## [0.1.58](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.57...v0.1.58) (2026-11-02)


### Bug Fixes

* **deps:** Update dependency black to v26.10.1 [SECURITY] ([#425](https://github.com/cloudquery/plugin-sdk-python/issues/425)) ([8bb8428](https://github.com/cloudquery/plugin-sdk-python/commit/8bb842837e11c294dc18d7864ed668d5f8d9beda))
* **deps:** Update dependency setuptools to v84 [SECURITY] ([#418](https://github.com/cloudquery/plugin-sdk-python/issues/418)) ([b5cec4e](https://github.com/cloudquery/plugin-sdk-python/commit/b5cec4e8ebf06693d387538649ffd6c4bde4629c))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.13.6 ([#428](https://github.com/cloudquery/plugin-sdk-python/issues/428)) ([0ba5b2c](https://github.com/cloudquery/plugin-sdk-python/commit/0ba5b2c2f8f35eb6d9dafdceecaad87ac9e45989))

## [0.1.57](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.56...v0.1.57) (2026-10-21)


### Bug Fixes

* Require certifi 2026.10.19 or later ([#421](https://github.com/cloudquery/plugin-sdk-python/issues/421)) ([c810667](https://github.com/cloudquery/plugin-sdk-python/commit/c8106678759cada903d5bc19e10b744c3de61a74))

## [0.1.56](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.55...v0.1.56) (2026-10-20)


### Bug Fixes

* Reject state changes from resolvers of an ended sync ([#417](https://github.com/cloudquery/plugin-sdk-python/issues/417)) ([bbd5b2e](https://github.com/cloudquery/plugin-sdk-python/commit/bbd5b2e573b00a141a4aeb21ba7f3ed27d532f99))
* Send checkpoints from resource hooks after their resources ([#419](https://github.com/cloudquery/plugin-sdk-python/issues/419)) ([fe8cc8f](https://github.com/cloudquery/plugin-sdk-python/commit/fe8cc8f72d6fbef382399e079b263ae647604e69))
* Use the computed queue size for child resolver pools ([#416](https://github.com/cloudquery/plugin-sdk-python/issues/416)) ([0a4b408](https://github.com/cloudquery/plugin-sdk-python/commit/0a4b4085570d9bb75c36bb44311337130b7b7cf3))

## [0.1.55](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.54...v0.1.55) (2026-10-20)


### Features

* Send state as checkpoints after the resources it covers ([#415](https://github.com/cloudquery/plugin-sdk-python/issues/415)) ([b5d79c8](https://github.com/cloudquery/plugin-sdk-python/commit/b5d79c8da1f1f913eb5f30225c4125cbaaca0b62))


### Bug Fixes

* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#385](https://github.com/cloudquery/plugin-sdk-python/issues/385)) ([faea392](https://github.com/cloudquery/plugin-sdk-python/commit/faea392b91bd4902359faef0f141e0b1b74527b7))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#387](https://github.com/cloudquery/plugin-sdk-python/issues/387)) ([e7814d1](https://github.com/cloudquery/plugin-sdk-python/commit/e7814d1a4c93fcc279c06d958b44760a07948041))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#388](https://github.com/cloudquery/plugin-sdk-python/issues/388)) ([13046ac](https://github.com/cloudquery/plugin-sdk-python/commit/13046ac85f9440d136988b23f393e59f0de74627))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#389](https://github.com/cloudquery/plugin-sdk-python/issues/389)) ([447bf67](https://github.com/cloudquery/plugin-sdk-python/commit/447bf67e17883e33940dcb7dd7727251f667c3d6))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#390](https://github.com/cloudquery/plugin-sdk-python/issues/390)) ([10e2c31](https://github.com/cloudquery/plugin-sdk-python/commit/10e2c31bd598e18a627aa4f4e619577ba2278ef3))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#391](https://github.com/cloudquery/plugin-sdk-python/issues/391)) ([85a3cdc](https://github.com/cloudquery/plugin-sdk-python/commit/85a3cdc725debbfec91ae4a98fbd8b80f7519e69))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#392](https://github.com/cloudquery/plugin-sdk-python/issues/392)) ([45ec16f](https://github.com/cloudquery/plugin-sdk-python/commit/45ec16f64db0c34315671220c26dda8da6d977ad))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#394](https://github.com/cloudquery/plugin-sdk-python/issues/394)) ([f935ee4](https://github.com/cloudquery/plugin-sdk-python/commit/f935ee474dad12340578809645ef862c9e323a6e))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#395](https://github.com/cloudquery/plugin-sdk-python/issues/395)) ([793e068](https://github.com/cloudquery/plugin-sdk-python/commit/793e0684bf521b76497ec471096fd4d3cb0792e7))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#396](https://github.com/cloudquery/plugin-sdk-python/issues/396)) ([1e2bd60](https://github.com/cloudquery/plugin-sdk-python/commit/1e2bd604be8881ed047f5d949d00d72bb5e66976))
* **deps:** Update dependency pytest to v9.0.3 [SECURITY] ([#397](https://github.com/cloudquery/plugin-sdk-python/issues/397)) ([41dd0e6](https://github.com/cloudquery/plugin-sdk-python/commit/41dd0e6da58001923fdae130c3836c66ac33603f))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.11.17 ([#402](https://github.com/cloudquery/plugin-sdk-python/issues/402)) ([cdc4dc8](https://github.com/cloudquery/plugin-sdk-python/commit/cdc4dc8996224667532b222ab5eddf9e7c7c6b16))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.11.26 ([#404](https://github.com/cloudquery/plugin-sdk-python/issues/404)) ([68422bc](https://github.com/cloudquery/plugin-sdk-python/commit/68422bc3607d502c77b695e298e130006cd2027f))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.11.8 ([#399](https://github.com/cloudquery/plugin-sdk-python/issues/399)) ([f080e0c](https://github.com/cloudquery/plugin-sdk-python/commit/f080e0ce12b7bfe4813bcb9ffc345dab1d39694c))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.12.1 ([#407](https://github.com/cloudquery/plugin-sdk-python/issues/407)) ([4a5f440](https://github.com/cloudquery/plugin-sdk-python/commit/4a5f440ace8d47ea553b8fcda6f0f46cf007243f))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.12.21 ([#413](https://github.com/cloudquery/plugin-sdk-python/issues/413)) ([489c847](https://github.com/cloudquery/plugin-sdk-python/commit/489c847e12c3856bbdb878e899718494682e87a7))
* **deps:** Update ghcr.io/astral-sh/uv Docker tag to v0.12.8 ([#410](https://github.com/cloudquery/plugin-sdk-python/issues/410)) ([7b13f96](https://github.com/cloudquery/plugin-sdk-python/commit/7b13f96ec01852a3555ab37125d03ee7b2762865))

## [0.1.54](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.53...v0.1.54) (2026-03-13)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.54 ([#374](https://github.com/cloudquery/plugin-sdk-python/issues/374)) ([9c0c11d](https://github.com/cloudquery/plugin-sdk-python/commit/9c0c11d49cf594f3981242316a3af79f084b8419))

## [0.1.53](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.52...v0.1.53) (2026-03-12)


### Bug Fixes

* **deps:** Update dependency black to v26.3.1 [SECURITY] ([#373](https://github.com/cloudquery/plugin-sdk-python/issues/373)) ([ef393d0](https://github.com/cloudquery/plugin-sdk-python/commit/ef393d02dd43eb9a4f844ae4c05b76d34b1d2690))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.53 ([#372](https://github.com/cloudquery/plugin-sdk-python/issues/372)) ([bd8c91d](https://github.com/cloudquery/plugin-sdk-python/commit/bd8c91d688ea3124c1362f2522ab56b7608662f8))
* **deps:** Update dependency numpy to v2.4.2 ([#370](https://github.com/cloudquery/plugin-sdk-python/issues/370)) ([9ce8eee](https://github.com/cloudquery/plugin-sdk-python/commit/9ce8eeef08b805df7c164c429d85f34c7c282deb))

## [0.1.52](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.51...v0.1.52) (2026-02-04)


### Bug Fixes

* **deps:** Update dependency black to v26 ([#363](https://github.com/cloudquery/plugin-sdk-python/issues/363)) ([f51028f](https://github.com/cloudquery/plugin-sdk-python/commit/f51028ffa8b895ac59f0ad77ecbdf3f5072c5aed))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.52 ([#369](https://github.com/cloudquery/plugin-sdk-python/issues/369)) ([734baa4](https://github.com/cloudquery/plugin-sdk-python/commit/734baa4294410efb53b49f0515bbe100c95573d4))
* **deps:** Update dependency numpy to v2.4.1 ([#360](https://github.com/cloudquery/plugin-sdk-python/issues/360)) ([a78bf2b](https://github.com/cloudquery/plugin-sdk-python/commit/a78bf2b4038974bcababa73fabade2d8ec69f108))
* **deps:** Update dependency packaging to v26 ([#364](https://github.com/cloudquery/plugin-sdk-python/issues/364)) ([3ced41a](https://github.com/cloudquery/plugin-sdk-python/commit/3ced41af7725d0956647cf75a3de407fcc877ca8))
* **deps:** Update dependency pandas to v3 ([#365](https://github.com/cloudquery/plugin-sdk-python/issues/365)) ([21458ad](https://github.com/cloudquery/plugin-sdk-python/commit/21458adf65b312f6cad2db7e189c01dc9fa02244))
* **deps:** Update dependency pyarrow to v23 ([#366](https://github.com/cloudquery/plugin-sdk-python/issues/366)) ([c4a0c5a](https://github.com/cloudquery/plugin-sdk-python/commit/c4a0c5a2cf76b416136ad12155bc91d42e744021))
* **deps:** Update dependency pytest to v9 ([#367](https://github.com/cloudquery/plugin-sdk-python/issues/367)) ([c246344](https://github.com/cloudquery/plugin-sdk-python/commit/c2463442b3d1cac211ce51e1307f9ba424954bdc))
* **deps:** Update dependency tomli to v2.4.0 ([#361](https://github.com/cloudquery/plugin-sdk-python/issues/361)) ([e2e4941](https://github.com/cloudquery/plugin-sdk-python/commit/e2e4941e1f3bfab6fd65ed002d874e63b794e37d))

## [0.1.51](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.50...v0.1.51) (2026-01-02)


### Bug Fixes

* **deps:** Update dependency black to v25.11.0 ([#351](https://github.com/cloudquery/plugin-sdk-python/issues/351)) ([c0e84aa](https://github.com/cloudquery/plugin-sdk-python/commit/c0e84aa7d129b544126d2f57e9c38102233fe15b))
* **deps:** Update dependency black to v25.12.0 ([#353](https://github.com/cloudquery/plugin-sdk-python/issues/353)) ([9fe6a7e](https://github.com/cloudquery/plugin-sdk-python/commit/9fe6a7e281036832d3eeb784723864d8a1d39aa4))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.50 ([#348](https://github.com/cloudquery/plugin-sdk-python/issues/348)) ([567cd9b](https://github.com/cloudquery/plugin-sdk-python/commit/567cd9b8f613626d4f418fa8cf9c5833445838db))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.51 ([#359](https://github.com/cloudquery/plugin-sdk-python/issues/359)) ([e9e47c3](https://github.com/cloudquery/plugin-sdk-python/commit/e9e47c3ad9a770a4696ad505b119ea9f9454d91c))
* **deps:** Update dependency exceptiongroup to v1.3.1 ([#349](https://github.com/cloudquery/plugin-sdk-python/issues/349)) ([4a47faf](https://github.com/cloudquery/plugin-sdk-python/commit/4a47faf2090fe7b3cad78c9de006b4af79562a8b))
* **deps:** Update dependency grpcio to v1.76.0 ([#346](https://github.com/cloudquery/plugin-sdk-python/issues/346)) ([e44c981](https://github.com/cloudquery/plugin-sdk-python/commit/e44c9811fcc4db83b46fbb495f99fc4a3f9ec722))
* **deps:** Update dependency grpcio-tools to v1.76.0 ([#347](https://github.com/cloudquery/plugin-sdk-python/issues/347)) ([431e035](https://github.com/cloudquery/plugin-sdk-python/commit/431e035e87cc8353cc845304cd1d2c189aadc995))
* **deps:** Update dependency iniconfig to v2.3.0 ([#352](https://github.com/cloudquery/plugin-sdk-python/issues/352)) ([0800b74](https://github.com/cloudquery/plugin-sdk-python/commit/0800b742b0c9373c6d9f3a23e8c90d73a7dcc703))
* **deps:** Update dependency numpy to v2.3.4 ([#343](https://github.com/cloudquery/plugin-sdk-python/issues/343)) ([ec0494b](https://github.com/cloudquery/plugin-sdk-python/commit/ec0494b1759e9a86b2e841f26b7e722fdd7b5d96))
* **deps:** Update dependency numpy to v2.3.5 ([#350](https://github.com/cloudquery/plugin-sdk-python/issues/350)) ([aef9974](https://github.com/cloudquery/plugin-sdk-python/commit/aef99744be46038c960e1aa732f335611d7d09e1))
* **deps:** Update dependency structlog to v25.5.0 ([#355](https://github.com/cloudquery/plugin-sdk-python/issues/355)) ([2c63405](https://github.com/cloudquery/plugin-sdk-python/commit/2c634058be3b8df64dfbdab7f27fd8c65ff0af89))
* **deps:** Update dependency tomli to v2.3.0 ([#356](https://github.com/cloudquery/plugin-sdk-python/issues/356)) ([7bf9c36](https://github.com/cloudquery/plugin-sdk-python/commit/7bf9c36efdd5f794a8f624c3e33a58c0ac116b6b))
* **deps:** Update dependency tzdata to v2025.3 ([#357](https://github.com/cloudquery/plugin-sdk-python/issues/357)) ([4d7e925](https://github.com/cloudquery/plugin-sdk-python/commit/4d7e9253b70409cdf6be364356c22d86aaa20502))

## [0.1.50](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.49...v0.1.50) (2025-10-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.49 ([#341](https://github.com/cloudquery/plugin-sdk-python/issues/341)) ([408ab94](https://github.com/cloudquery/plugin-sdk-python/commit/408ab940b037510ff97dfb77d02bc167d5a900d4))
* **deps:** Update dependency grpcio-tools to v1.75.1 ([#331](https://github.com/cloudquery/plugin-sdk-python/issues/331)) ([381b602](https://github.com/cloudquery/plugin-sdk-python/commit/381b60251ed19dfac0d4f39ecd4e6c04091cf8ae))
* **deps:** Update dependency packaging to v25 ([#338](https://github.com/cloudquery/plugin-sdk-python/issues/338)) ([5083c66](https://github.com/cloudquery/plugin-sdk-python/commit/5083c663160510837fe0289f4ecfe700267c66f2))

## [0.1.49](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.48...v0.1.49) (2025-10-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.48 ([#329](https://github.com/cloudquery/plugin-sdk-python/issues/329)) ([8f911a4](https://github.com/cloudquery/plugin-sdk-python/commit/8f911a42ec8aefbffe7cbc67ab48694a7b66c4f3))
* **deps:** Update dependency grpcio to v1.75.1 ([#330](https://github.com/cloudquery/plugin-sdk-python/issues/330)) ([990bf23](https://github.com/cloudquery/plugin-sdk-python/commit/990bf23f71a763cd2162fb56473b0bdb87d82fe6))
* **deps:** Update dependency MarkupSafe to v3.0.3 ([#332](https://github.com/cloudquery/plugin-sdk-python/issues/332)) ([b07bff3](https://github.com/cloudquery/plugin-sdk-python/commit/b07bff38b9af88f020ba1f732c816b34f30f7172))
* **deps:** Update dependency pandas to v2.3.3 ([#333](https://github.com/cloudquery/plugin-sdk-python/issues/333)) ([39877e7](https://github.com/cloudquery/plugin-sdk-python/commit/39877e7a8dcc1052bb0f5f80368ed252b1e959ac))
* **deps:** Update dependency pyarrow to v21 ([#339](https://github.com/cloudquery/plugin-sdk-python/issues/339)) ([ff1a04e](https://github.com/cloudquery/plugin-sdk-python/commit/ff1a04ee9b5eadcbd2784380e2879a7f49854397))
* **deps:** Update dependency tzdata to v2025.2 ([#334](https://github.com/cloudquery/plugin-sdk-python/issues/334)) ([93f5a9e](https://github.com/cloudquery/plugin-sdk-python/commit/93f5a9edaf11ae82bb0b74ab6de56bbf7002fdb9))

## [0.1.48](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.47...v0.1.48) (2025-10-01)


### Bug Fixes

* **deps:** Update dependency black to v25.9.0 ([#325](https://github.com/cloudquery/plugin-sdk-python/issues/325)) ([a66f85d](https://github.com/cloudquery/plugin-sdk-python/commit/a66f85d1a2c766322ff023597d013dacde44064f))
* **deps:** Update dependency grpcio to v1.75.0 ([#326](https://github.com/cloudquery/plugin-sdk-python/issues/326)) ([f6ef4e8](https://github.com/cloudquery/plugin-sdk-python/commit/f6ef4e881cc39037613ba85cd5a436c6919bc3bc))
* **deps:** Update dependency grpcio-tools to v1.75.0 ([#327](https://github.com/cloudquery/plugin-sdk-python/issues/327)) ([c5633c0](https://github.com/cloudquery/plugin-sdk-python/commit/c5633c0e8e1e7fa8de8b2564e51ee93b1810f2e7))
* **deps:** Update dependency numpy to v2.3.3 ([#322](https://github.com/cloudquery/plugin-sdk-python/issues/322)) ([4bc94f5](https://github.com/cloudquery/plugin-sdk-python/commit/4bc94f5c8f0cba89ca8460b53f836a2c74e380d9))
* **deps:** Update dependency pytest to v8.4.2 ([#323](https://github.com/cloudquery/plugin-sdk-python/issues/323)) ([67d88c2](https://github.com/cloudquery/plugin-sdk-python/commit/67d88c20448d13479f82288d05dcf82455a07e65))
* **deps:** Update dependency structlog to v25.4.0 ([#328](https://github.com/cloudquery/plugin-sdk-python/issues/328)) ([d27045d](https://github.com/cloudquery/plugin-sdk-python/commit/d27045d8fd50fce6ca285b651663d2d633011a7d))

## [0.1.47](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.46...v0.1.47) (2025-09-03)


### Features

* Report table errors from plugins via gRPC ([#320](https://github.com/cloudquery/plugin-sdk-python/issues/320)) ([79d026e](https://github.com/cloudquery/plugin-sdk-python/commit/79d026e494f487d35d13cd1d03801d02e7407320))


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.47 ([#318](https://github.com/cloudquery/plugin-sdk-python/issues/318)) ([cc679a3](https://github.com/cloudquery/plugin-sdk-python/commit/cc679a3bf921bb8d1043cedec979a1b0bad41af9))

## [0.1.46](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.45...v0.1.46) (2025-09-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.46 ([#313](https://github.com/cloudquery/plugin-sdk-python/issues/313)) ([a7a8125](https://github.com/cloudquery/plugin-sdk-python/commit/a7a8125c0d51f76e0003d762bdc8e765ca19272b))
* **deps:** Update dependency grpcio to v1.74.0 ([#308](https://github.com/cloudquery/plugin-sdk-python/issues/308)) ([767ec9c](https://github.com/cloudquery/plugin-sdk-python/commit/767ec9c9e8c052243b0dffb3757957748cdfeaec))
* **deps:** Update dependency grpcio-tools to v1.74.0 ([#309](https://github.com/cloudquery/plugin-sdk-python/issues/309)) ([3fd3082](https://github.com/cloudquery/plugin-sdk-python/commit/3fd3082000bd2ba6f7a72ebafd87bf761c149a99))
* **deps:** Update dependency iniconfig to v2.1.0 ([#311](https://github.com/cloudquery/plugin-sdk-python/issues/311)) ([3de934d](https://github.com/cloudquery/plugin-sdk-python/commit/3de934d6cd65596a2c16a92cfcda1ce844c6e88e))
* **deps:** Update dependency numpy to v2.3.2 ([#312](https://github.com/cloudquery/plugin-sdk-python/issues/312)) ([f131e4d](https://github.com/cloudquery/plugin-sdk-python/commit/f131e4d9d988953f2695149416b0e5f4a6b03897))
* **deps:** Update dependency pandas to v2.3.2 ([#314](https://github.com/cloudquery/plugin-sdk-python/issues/314)) ([03acb36](https://github.com/cloudquery/plugin-sdk-python/commit/03acb369118732c390b68fa0efc4d5de2af64602))
* **deps:** Update dependency pluggy to v1.6.0 ([#315](https://github.com/cloudquery/plugin-sdk-python/issues/315)) ([048bd13](https://github.com/cloudquery/plugin-sdk-python/commit/048bd1329000b115e3d1150c9329453c372919e5))
* **deps:** Update dependency pytest to v8.4.1 ([#316](https://github.com/cloudquery/plugin-sdk-python/issues/316)) ([990f695](https://github.com/cloudquery/plugin-sdk-python/commit/990f6952f5e179528ede9b7a2484300db3e0f3fd))
* **deps:** Update dependency pytz to v2025.2 ([#317](https://github.com/cloudquery/plugin-sdk-python/issues/317)) ([2ad07fe](https://github.com/cloudquery/plugin-sdk-python/commit/2ad07fe63a4d6b8be9d52f0d02d4b40a29bd89cb))

## [0.1.45](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.44...v0.1.45) (2025-07-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.44 ([#303](https://github.com/cloudquery/plugin-sdk-python/issues/303)) ([aefd9e1](https://github.com/cloudquery/plugin-sdk-python/commit/aefd9e1f1e4189301ad92bb171612613b6a9dedc))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.45 ([#306](https://github.com/cloudquery/plugin-sdk-python/issues/306)) ([e31f6a0](https://github.com/cloudquery/plugin-sdk-python/commit/e31f6a0b70931d91f7575e145c7bf9eae51a1efa))
* **deps:** Update dependency exceptiongroup to v1.3.0 ([#304](https://github.com/cloudquery/plugin-sdk-python/issues/304)) ([73e911f](https://github.com/cloudquery/plugin-sdk-python/commit/73e911f766cda03a342b5f2bf1a51b5f8b0e0d57))
* **deps:** Update dependency grpcio to v1.73.0 ([#305](https://github.com/cloudquery/plugin-sdk-python/issues/305)) ([9c9ee6c](https://github.com/cloudquery/plugin-sdk-python/commit/9c9ee6cd9b47428d2ce7ef7cb890907661bc039d))
* **deps:** Update dependency protobuf to v5.29.5 [SECURITY] ([#301](https://github.com/cloudquery/plugin-sdk-python/issues/301)) ([dbc81e3](https://github.com/cloudquery/plugin-sdk-python/commit/dbc81e3e20a5e5a359dc219bd8a885162f4dce2a))

## [0.1.44](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.43...v0.1.44) (2025-05-09)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.43 ([#300](https://github.com/cloudquery/plugin-sdk-python/issues/300)) ([addbf20](https://github.com/cloudquery/plugin-sdk-python/commit/addbf2043330e6e6d78a94b00e8605cf1de21039))
* **deps:** Update dependency grpcio to v1.71.0 ([#299](https://github.com/cloudquery/plugin-sdk-python/issues/299)) ([ffce9eb](https://github.com/cloudquery/plugin-sdk-python/commit/ffce9eba5c125db08a7e8ec46d33520e2991a27d))
* **deps:** Update dependency numpy to v2.2.5 ([#295](https://github.com/cloudquery/plugin-sdk-python/issues/295)) ([21a5637](https://github.com/cloudquery/plugin-sdk-python/commit/21a563717a7a1e652443225dc54574a4f24691a0))
* **deps:** Update dependency pytest to v8.3.5 ([#296](https://github.com/cloudquery/plugin-sdk-python/issues/296)) ([5cc3e5e](https://github.com/cloudquery/plugin-sdk-python/commit/5cc3e5e30e2786cbfee58b1488c75caa335a092e))

## [0.1.43](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.42...v0.1.43) (2025-04-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.42 ([#294](https://github.com/cloudquery/plugin-sdk-python/issues/294)) ([5220174](https://github.com/cloudquery/plugin-sdk-python/commit/5220174beb1459de4bf5458b7c94b12d55371529))
* **deps:** Update dependency numpy to v2.2.4 ([#291](https://github.com/cloudquery/plugin-sdk-python/issues/291)) ([45a9f5b](https://github.com/cloudquery/plugin-sdk-python/commit/45a9f5b18a9531973e7e6c7f8909109e9b3a719a))
* **deps:** Update dependency protobuf to v5.29.4 ([#292](https://github.com/cloudquery/plugin-sdk-python/issues/292)) ([8480317](https://github.com/cloudquery/plugin-sdk-python/commit/84803177b9d3a164d9e47c30659ff8a1a0a4b36d))

## [0.1.42](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.41...v0.1.42) (2025-03-06)


### Bug Fixes

* **deps:** Update dependency black to v25 ([#287](https://github.com/cloudquery/plugin-sdk-python/issues/287)) ([dca6df3](https://github.com/cloudquery/plugin-sdk-python/commit/dca6df39f8fd94174add2f0799852f0c246f8c70))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.41 ([#289](https://github.com/cloudquery/plugin-sdk-python/issues/289)) ([17d6e4a](https://github.com/cloudquery/plugin-sdk-python/commit/17d6e4a0a4034d995bd5135cea094dfd2d8893c1))
* **deps:** Update dependency Jinja2 to v3.1.6 [SECURITY] ([#290](https://github.com/cloudquery/plugin-sdk-python/issues/290)) ([995fb93](https://github.com/cloudquery/plugin-sdk-python/commit/995fb93e34895afc0128fbb2ff82eeaa9e7d5aa8))
* **deps:** Update dependency numpy to v2.2.3 ([#284](https://github.com/cloudquery/plugin-sdk-python/issues/284)) ([d7d344a](https://github.com/cloudquery/plugin-sdk-python/commit/d7d344a7bacef1f24cad800d4bf45c92b2c4bc9b))
* **deps:** Update dependency pyarrow to v19.0.1 ([#285](https://github.com/cloudquery/plugin-sdk-python/issues/285)) ([29dda77](https://github.com/cloudquery/plugin-sdk-python/commit/29dda775f6479b13929a93fe7646502a0871df57))
* **deps:** Update dependency pytz to v2025 ([#288](https://github.com/cloudquery/plugin-sdk-python/issues/288)) ([9134d63](https://github.com/cloudquery/plugin-sdk-python/commit/9134d6384ba9e6db8c24110c7e28832cd427cb60))

## [0.1.41](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.40...v0.1.41) (2025-02-03)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.40 ([#283](https://github.com/cloudquery/plugin-sdk-python/issues/283)) ([2ad2aff](https://github.com/cloudquery/plugin-sdk-python/commit/2ad2aff1682b32fc8c0ccc665e4ebce36ed1991a))
* **deps:** Update dependency grpcio to v1.70.0 ([#278](https://github.com/cloudquery/plugin-sdk-python/issues/278)) ([323c94f](https://github.com/cloudquery/plugin-sdk-python/commit/323c94f3923d4d353f06acac38fa85f5af845f47))
* **deps:** Update dependency grpcio-tools to v1.70.0 ([#279](https://github.com/cloudquery/plugin-sdk-python/issues/279)) ([6e3598f](https://github.com/cloudquery/plugin-sdk-python/commit/6e3598fb097c1c2be012b2ac1b5f02c34a71a386))
* **deps:** Update dependency numpy to v2.2.2 ([#275](https://github.com/cloudquery/plugin-sdk-python/issues/275)) ([1588459](https://github.com/cloudquery/plugin-sdk-python/commit/1588459bc9381319f9acb469a5ee888647cb1aec))
* **deps:** Update dependency protobuf to v5.29.3 ([#276](https://github.com/cloudquery/plugin-sdk-python/issues/276)) ([2ff79da](https://github.com/cloudquery/plugin-sdk-python/commit/2ff79da1a55a724650329f349e9aa5c8389e53eb))
* **deps:** Update dependency pyarrow to v19 ([#280](https://github.com/cloudquery/plugin-sdk-python/issues/280)) ([c5f06dc](https://github.com/cloudquery/plugin-sdk-python/commit/c5f06dc58be6816b1e600925245fcc06eb30d030))
* **deps:** Update dependency structlog to v25 ([#281](https://github.com/cloudquery/plugin-sdk-python/issues/281)) ([e78c775](https://github.com/cloudquery/plugin-sdk-python/commit/e78c775422a94d0fd8e3c36d38f230197b6fce19))
* **deps:** Update dependency tzdata to v2025 ([#282](https://github.com/cloudquery/plugin-sdk-python/issues/282)) ([016a074](https://github.com/cloudquery/plugin-sdk-python/commit/016a0740dc063abadb4d4200375c209071eacd3e))

## [0.1.40](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.39...v0.1.40) (2025-01-07)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.39 ([#273](https://github.com/cloudquery/plugin-sdk-python/issues/273)) ([d7b7590](https://github.com/cloudquery/plugin-sdk-python/commit/d7b7590168a8109d26ec9170e8ac66586bb827db))
* **deps:** Update dependency numpy to v2.2.1 ([#270](https://github.com/cloudquery/plugin-sdk-python/issues/270)) ([0077c26](https://github.com/cloudquery/plugin-sdk-python/commit/0077c2683235f06ceadb76d487c7d784033eed3e))
* **deps:** Update dependency protobuf to v5.29.2 ([#269](https://github.com/cloudquery/plugin-sdk-python/issues/269)) ([6a1e021](https://github.com/cloudquery/plugin-sdk-python/commit/6a1e021d4a7c0cbbef7eec67416b43d101f33bf1))
* **deps:** Update dependency six to v1.17.0 ([#272](https://github.com/cloudquery/plugin-sdk-python/issues/272)) ([f3733b7](https://github.com/cloudquery/plugin-sdk-python/commit/f3733b76604527b15aae68bee1e38e83961fad50))

## [0.1.39](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.38...v0.1.39) (2024-12-24)


### Bug Fixes

* **deps:** Update dependency Jinja2 to v3.1.5 ([#267](https://github.com/cloudquery/plugin-sdk-python/issues/267)) ([fd445a1](https://github.com/cloudquery/plugin-sdk-python/commit/fd445a1301ee59f24373535a63f16184febfe141))

## [0.1.38](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.37...v0.1.38) (2024-12-02)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.38 ([#260](https://github.com/cloudquery/plugin-sdk-python/issues/260)) ([10d7f2c](https://github.com/cloudquery/plugin-sdk-python/commit/10d7f2ccd0871f23a3942cea87c90a3a53037666))
* **deps:** Update dependency grpcio to v1.68.0 ([#255](https://github.com/cloudquery/plugin-sdk-python/issues/255)) ([83ce2a3](https://github.com/cloudquery/plugin-sdk-python/commit/83ce2a399bb19570a663d622a90dafe0a112d736))
* **deps:** Update dependency grpcio to v1.68.1 ([#261](https://github.com/cloudquery/plugin-sdk-python/issues/261)) ([eb06ffb](https://github.com/cloudquery/plugin-sdk-python/commit/eb06ffb192964670d0bda0b7dfa24b1ef0ddb255))
* **deps:** Update dependency grpcio-tools to v1.68.0 ([#257](https://github.com/cloudquery/plugin-sdk-python/issues/257)) ([b931c99](https://github.com/cloudquery/plugin-sdk-python/commit/b931c9914b42808a672b976b72fe6cd0937c8a40))
* **deps:** Update dependency grpcio-tools to v1.68.1 ([#262](https://github.com/cloudquery/plugin-sdk-python/issues/262)) ([4e8584c](https://github.com/cloudquery/plugin-sdk-python/commit/4e8584c7556a50d0bd53740e4fa2a84d79ce08a0))
* **deps:** Update dependency numpy to v2.1.3 ([#254](https://github.com/cloudquery/plugin-sdk-python/issues/254)) ([c0a87e6](https://github.com/cloudquery/plugin-sdk-python/commit/c0a87e627bc12802122304a104516ea89146a338))
* **deps:** Update dependency packaging to v24.2 ([#258](https://github.com/cloudquery/plugin-sdk-python/issues/258)) ([d323a09](https://github.com/cloudquery/plugin-sdk-python/commit/d323a09194320d348ef384c23ec502b151499007))
* **deps:** Update dependency protobuf to v5.29.0 ([#264](https://github.com/cloudquery/plugin-sdk-python/issues/264)) ([dbe63d7](https://github.com/cloudquery/plugin-sdk-python/commit/dbe63d74966ea5669ce2cdb21048a3cddf2ee44e))
* **deps:** Update dependency pyarrow to v18.1.0 ([#265](https://github.com/cloudquery/plugin-sdk-python/issues/265)) ([cbcfd95](https://github.com/cloudquery/plugin-sdk-python/commit/cbcfd9599f4179de861330eea519087f47d65839))
* **deps:** Update dependency pytest to v8.3.4 ([#263](https://github.com/cloudquery/plugin-sdk-python/issues/263)) ([b6882f0](https://github.com/cloudquery/plugin-sdk-python/commit/b6882f0eee74a47d267a83689122e67934074da5))
* **deps:** Update dependency tomli to v2.1.0 ([#259](https://github.com/cloudquery/plugin-sdk-python/issues/259)) ([6651357](https://github.com/cloudquery/plugin-sdk-python/commit/6651357263d89ac7ac50bd054563c77eb196187e))
* **deps:** Update dependency tomli to v2.2.1 ([#266](https://github.com/cloudquery/plugin-sdk-python/issues/266)) ([89c49c0](https://github.com/cloudquery/plugin-sdk-python/commit/89c49c04cc4c413fa5668466318b2c9ac0a68fb5))

## [0.1.37](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.36...v0.1.37) (2024-11-04)


### Bug Fixes

* **deps:** Update dependency black to v24.10.0 ([#248](https://github.com/cloudquery/plugin-sdk-python/issues/248)) ([a5b63c6](https://github.com/cloudquery/plugin-sdk-python/commit/a5b63c614a795ef7f456bd3d22c1208e0ec75009))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.37 ([#253](https://github.com/cloudquery/plugin-sdk-python/issues/253)) ([040dc2b](https://github.com/cloudquery/plugin-sdk-python/commit/040dc2b92c17fdc0db671e08e61315393f2b5f0d))
* **deps:** Update dependency grpcio to v1.67.1 ([#249](https://github.com/cloudquery/plugin-sdk-python/issues/249)) ([05dd532](https://github.com/cloudquery/plugin-sdk-python/commit/05dd5322bed7c35bf3006bb161f92ed0014b0316))
* **deps:** Update dependency grpcio-tools to v1.67.1 ([#250](https://github.com/cloudquery/plugin-sdk-python/issues/250)) ([a9a0fe5](https://github.com/cloudquery/plugin-sdk-python/commit/a9a0fe560a314ab05466acc3b06de43becc77046))
* **deps:** Update dependency MarkupSafe to v3 ([#252](https://github.com/cloudquery/plugin-sdk-python/issues/252)) ([d3dbd3f](https://github.com/cloudquery/plugin-sdk-python/commit/d3dbd3f67a3a5fab8ea069cc12cdf231d4df8e3e))
* **deps:** Update dependency numpy to v2.1.2 ([#244](https://github.com/cloudquery/plugin-sdk-python/issues/244)) ([fc45d99](https://github.com/cloudquery/plugin-sdk-python/commit/fc45d99d0d4c1d667c45515cee774887e3bae2f6))
* **deps:** Update dependency protobuf to v5.28.3 ([#245](https://github.com/cloudquery/plugin-sdk-python/issues/245)) ([192260e](https://github.com/cloudquery/plugin-sdk-python/commit/192260e68fc11946b19c2269c91f2dad5df63c53))
* **deps:** Update dependency tomli to v2.0.2 ([#247](https://github.com/cloudquery/plugin-sdk-python/issues/247)) ([09fbc66](https://github.com/cloudquery/plugin-sdk-python/commit/09fbc6638b273cab07b156a7df306428d894fc4a))
* **deps:** Update python Docker tag to v3.13 ([#251](https://github.com/cloudquery/plugin-sdk-python/issues/251)) ([0ad38dd](https://github.com/cloudquery/plugin-sdk-python/commit/0ad38dddbd74d7de73421bed2d1e91b89b43833a))

## [0.1.36](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.35...v0.1.36) (2024-10-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.35 ([#232](https://github.com/cloudquery/plugin-sdk-python/issues/232)) ([d01b653](https://github.com/cloudquery/plugin-sdk-python/commit/d01b653f17c3a608264b5196797448e3a3c65b41))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.36 ([#243](https://github.com/cloudquery/plugin-sdk-python/issues/243)) ([65d1dcb](https://github.com/cloudquery/plugin-sdk-python/commit/65d1dcbe1d06b38bfbfb4b6982bec5f043ad6409))
* **deps:** Update dependency grpcio to v1.66.2 ([#235](https://github.com/cloudquery/plugin-sdk-python/issues/235)) ([94253fe](https://github.com/cloudquery/plugin-sdk-python/commit/94253fe110fe42f34249b520eb13f2b993eff41e))
* **deps:** Update dependency grpcio-tools to v1.66.2 ([#236](https://github.com/cloudquery/plugin-sdk-python/issues/236)) ([549016e](https://github.com/cloudquery/plugin-sdk-python/commit/549016ee0541ad77e1090da2afc747db9431eb6b))
* **deps:** Update dependency numpy to v2.1.1 ([#237](https://github.com/cloudquery/plugin-sdk-python/issues/237)) ([b9182a5](https://github.com/cloudquery/plugin-sdk-python/commit/b9182a5813ab5ab995d92d20e815cdc3cf0665dc))
* **deps:** Update dependency pandas to v2.2.3 ([#238](https://github.com/cloudquery/plugin-sdk-python/issues/238)) ([3f24bb2](https://github.com/cloudquery/plugin-sdk-python/commit/3f24bb2d8c5d458d361dd9d7c7f378c046f78276))
* **deps:** Update dependency protobuf to v5.28.2 ([#239](https://github.com/cloudquery/plugin-sdk-python/issues/239)) ([8727b23](https://github.com/cloudquery/plugin-sdk-python/commit/8727b230a92860441102a4f88b96dc198638aab7))
* **deps:** Update dependency pytest to v8.3.3 ([#240](https://github.com/cloudquery/plugin-sdk-python/issues/240)) ([f5c3397](https://github.com/cloudquery/plugin-sdk-python/commit/f5c3397524fc76e155428e49770ac195f6bb0ac6))
* **deps:** Update dependency pytz to v2024.2 ([#241](https://github.com/cloudquery/plugin-sdk-python/issues/241)) ([e3b2f37](https://github.com/cloudquery/plugin-sdk-python/commit/e3b2f3789837c74cdbb8a4f2618e6dc4c283a445))
* **deps:** Update dependency tzdata to v2024.2 ([#242](https://github.com/cloudquery/plugin-sdk-python/issues/242)) ([655e5ba](https://github.com/cloudquery/plugin-sdk-python/commit/655e5ba1eb2db52e7f061393fb11222edba51df8))

## [0.1.35](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.34...v0.1.35) (2024-09-04)


### Bug Fixes

* **deps:** Update dependency black to v24.8.0 ([#225](https://github.com/cloudquery/plugin-sdk-python/issues/225)) ([e380771](https://github.com/cloudquery/plugin-sdk-python/commit/e380771a3c57cea3596ec1ddfd570363c2e8aa3f))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.34 ([#231](https://github.com/cloudquery/plugin-sdk-python/issues/231)) ([ee5f3a9](https://github.com/cloudquery/plugin-sdk-python/commit/ee5f3a900b5f10458d1cbe4c9a9a833ea4f6f295))
* **deps:** Update dependency grpcio to v1.66.1 ([#226](https://github.com/cloudquery/plugin-sdk-python/issues/226)) ([5f6bcac](https://github.com/cloudquery/plugin-sdk-python/commit/5f6bcace644ce2e7858223d2bb5bf674da28f406))
* **deps:** Update dependency grpcio-tools to v1.66.1 ([#228](https://github.com/cloudquery/plugin-sdk-python/issues/228)) ([20a219c](https://github.com/cloudquery/plugin-sdk-python/commit/20a219c1dab2c6f03226ff98af871265d7824a0c))
* **deps:** Update dependency numpy to v2.1.0 ([#229](https://github.com/cloudquery/plugin-sdk-python/issues/229)) ([23f58ed](https://github.com/cloudquery/plugin-sdk-python/commit/23f58ed81d408ede248760144aebcff3143513ae))
* **deps:** Update dependency protobuf to v5.28.0 ([#230](https://github.com/cloudquery/plugin-sdk-python/issues/230)) ([dbefcd8](https://github.com/cloudquery/plugin-sdk-python/commit/dbefcd8119644bcbc4f637a008121115a7ade3fa))

## [0.1.34](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.33...v0.1.34) (2024-08-21)


### Features

* Enable destination plugins to do reads (for backend) ([#223](https://github.com/cloudquery/plugin-sdk-python/issues/223)) ([829f552](https://github.com/cloudquery/plugin-sdk-python/commit/829f55217839c29128bf839ee556b1679ed21b59))

## [0.1.33](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.32...v0.1.33) (2024-08-14)


### Bug Fixes

* dont error when field has no metadata. ([#221](https://github.com/cloudquery/plugin-sdk-python/issues/221)) ([aac99a9](https://github.com/cloudquery/plugin-sdk-python/commit/aac99a967d0e1a089794f5c53aee4cdd4f6d80cd))

## [0.1.32](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.31...v0.1.32) (2024-08-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.33 ([#220](https://github.com/cloudquery/plugin-sdk-python/issues/220)) ([33ad65f](https://github.com/cloudquery/plugin-sdk-python/commit/33ad65f9796138a1603dadb38820dc5ab4f25c90))
* **deps:** Update dependency exceptiongroup to v1.2.2 ([#211](https://github.com/cloudquery/plugin-sdk-python/issues/211)) ([ea7f54b](https://github.com/cloudquery/plugin-sdk-python/commit/ea7f54b7f9576e078254e51d56d7cbd2c0e30b70))
* **deps:** Update dependency grpcio to v1.65.2 ([#215](https://github.com/cloudquery/plugin-sdk-python/issues/215)) ([0936749](https://github.com/cloudquery/plugin-sdk-python/commit/0936749c906626e7b6c26675e60301002b00673c))
* **deps:** Update dependency grpcio-tools to v1.65.2 ([#216](https://github.com/cloudquery/plugin-sdk-python/issues/216)) ([c4887ee](https://github.com/cloudquery/plugin-sdk-python/commit/c4887ee4d3ce9b44cbf05cbf4e0fb3717c47b898))
* **deps:** Update dependency numpy to v2.0.1 ([#212](https://github.com/cloudquery/plugin-sdk-python/issues/212)) ([f460c5b](https://github.com/cloudquery/plugin-sdk-python/commit/f460c5b104a7ae0295c9d31daccdb91e9698936d))
* **deps:** Update dependency protobuf to v5.27.3 ([#214](https://github.com/cloudquery/plugin-sdk-python/issues/214)) ([1f50a0c](https://github.com/cloudquery/plugin-sdk-python/commit/1f50a0c6c592b3d4bb8d9bfde075bfee23347def))
* **deps:** Update dependency pyarrow to v17 ([#219](https://github.com/cloudquery/plugin-sdk-python/issues/219)) ([766bba9](https://github.com/cloudquery/plugin-sdk-python/commit/766bba98245f8aebd79c5e093fe9697a8acbbbf3))
* **deps:** Update dependency pytest to v8.3.2 ([#217](https://github.com/cloudquery/plugin-sdk-python/issues/217)) ([5c1d110](https://github.com/cloudquery/plugin-sdk-python/commit/5c1d11079645ba1e83304ab506c20c9a502cccfd))
* **deps:** Update dependency structlog to v24.4.0 ([#218](https://github.com/cloudquery/plugin-sdk-python/issues/218)) ([f320480](https://github.com/cloudquery/plugin-sdk-python/commit/f320480797fc1d4edac7df592616e29cd50a2aba))

## [0.1.31](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.30...v0.1.31) (2024-07-30)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.31 ([#208](https://github.com/cloudquery/plugin-sdk-python/issues/208)) ([f4f2f6d](https://github.com/cloudquery/plugin-sdk-python/commit/f4f2f6ddde89642cdd83033ed1acc98c2d83e113))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.32 ([#210](https://github.com/cloudquery/plugin-sdk-python/issues/210)) ([4ee3f53](https://github.com/cloudquery/plugin-sdk-python/commit/4ee3f53c0b62f67a5141c31674d65fc6ea6fa34d))

## [0.1.30](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.29...v0.1.30) (2024-07-17)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.30 ([#206](https://github.com/cloudquery/plugin-sdk-python/issues/206)) ([c7448c2](https://github.com/cloudquery/plugin-sdk-python/commit/c7448c2a163592978690edbd493554ae9faa8bf3))

## [0.1.29](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.28...v0.1.29) (2024-07-11)


### Bug Fixes

* Relax python-dateutil version requirement ([#203](https://github.com/cloudquery/plugin-sdk-python/issues/203)) ([dec6cfe](https://github.com/cloudquery/plugin-sdk-python/commit/dec6cfe497d5c8912c8db8cc0365e4fe346e4ae2))

## [0.1.28](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.27...v0.1.28) (2024-07-08)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.29 ([#199](https://github.com/cloudquery/plugin-sdk-python/issues/199)) ([ed47946](https://github.com/cloudquery/plugin-sdk-python/commit/ed47946b6b658a6ca3a196b26cd22471cad4c00b))
* **deps:** Update dependency pyarrow to v16 ([#200](https://github.com/cloudquery/plugin-sdk-python/issues/200)) ([8c625c3](https://github.com/cloudquery/plugin-sdk-python/commit/8c625c36bbd04a4b828e49b9416547eb0a1c4783))
* **deps:** Update dependency structlog to v24 ([#201](https://github.com/cloudquery/plugin-sdk-python/issues/201)) ([d964cf1](https://github.com/cloudquery/plugin-sdk-python/commit/d964cf131aad22e155e037cc7411ac399c986ba3))

## [0.1.27](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.26...v0.1.27) (2024-07-08)


### Features

* State Client ([#198](https://github.com/cloudquery/plugin-sdk-python/issues/198)) ([3193879](https://github.com/cloudquery/plugin-sdk-python/commit/3193879e57fe84d5cdbffeddf25bb98cea5bef10))


### Bug Fixes

* **deps:** Update dependency grpcio to v1.64.1 ([#189](https://github.com/cloudquery/plugin-sdk-python/issues/189)) ([9cafffd](https://github.com/cloudquery/plugin-sdk-python/commit/9cafffdf22aa261a52f55d2148f008ce8d20ec5f))
* **deps:** Update dependency grpcio-tools to v1.64.1 ([#190](https://github.com/cloudquery/plugin-sdk-python/issues/190)) ([f7eea8d](https://github.com/cloudquery/plugin-sdk-python/commit/f7eea8d30a72e8f4226f75f4d0caef9be8bb36ae))
* **deps:** Update dependency packaging to v24.1 ([#194](https://github.com/cloudquery/plugin-sdk-python/issues/194)) ([73d18ca](https://github.com/cloudquery/plugin-sdk-python/commit/73d18ca673a1d86de622181fb21c10ed142c9b58))
* **deps:** Update dependency protobuf to v5.27.2 ([#192](https://github.com/cloudquery/plugin-sdk-python/issues/192)) ([b2e8673](https://github.com/cloudquery/plugin-sdk-python/commit/b2e8673bf4e212ca0983ef0fb1e0849859a466b5))
* **deps:** Update dependency pytest to v8.2.2 ([#193](https://github.com/cloudquery/plugin-sdk-python/issues/193)) ([e3b240e](https://github.com/cloudquery/plugin-sdk-python/commit/e3b240e594a046b65217b24cb34d53dcb2f9ac3d))
* **deps:** Update dependency python-dateutil to v2.9.0.post0 ([#195](https://github.com/cloudquery/plugin-sdk-python/issues/195)) ([a2835bb](https://github.com/cloudquery/plugin-sdk-python/commit/a2835bb8b0e3d810b21060d1f46a7873d1a3ea09))
* **deps:** Update dependency tzdata to v2024 ([#197](https://github.com/cloudquery/plugin-sdk-python/issues/197)) ([a6c7a10](https://github.com/cloudquery/plugin-sdk-python/commit/a6c7a1045e5e703e4ae5200a1c1b06f68f1a11c9))

## [0.1.26](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.25...v0.1.26) (2024-06-03)


### Bug Fixes

* Revert "fix(deps): Update dependency python-dateutil to v2.9.0.post0 ([#182](https://github.com/cloudquery/plugin-sdk-python/issues/182))" ([#186](https://github.com/cloudquery/plugin-sdk-python/issues/186)) ([2d45018](https://github.com/cloudquery/plugin-sdk-python/commit/2d450180c7843535a85ec6864893a23ac347876a))

## [0.1.25](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.24...v0.1.25) (2024-06-02)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.28 ([#185](https://github.com/cloudquery/plugin-sdk-python/issues/185)) ([34f26cf](https://github.com/cloudquery/plugin-sdk-python/commit/34f26cf0ee763f5225a60c9383e3256bf61f889e))
* **deps:** Update dependency grpcio to v1.64.0 ([#179](https://github.com/cloudquery/plugin-sdk-python/issues/179)) ([82b93ab](https://github.com/cloudquery/plugin-sdk-python/commit/82b93ab0291fe71ddd6b8facaebd444b05c4f9c1))
* **deps:** Update dependency grpcio-tools to v1.64.0 ([#180](https://github.com/cloudquery/plugin-sdk-python/issues/180)) ([0bca972](https://github.com/cloudquery/plugin-sdk-python/commit/0bca972cfdd9e395981b9228651e7740f27a6dad))
* **deps:** Update dependency Jinja2 to v3.1.4 ([#176](https://github.com/cloudquery/plugin-sdk-python/issues/176)) ([7717899](https://github.com/cloudquery/plugin-sdk-python/commit/7717899758987c90411350364b08628ccb1f3d70))
* **deps:** Update dependency protobuf to v5.27.0 ([#181](https://github.com/cloudquery/plugin-sdk-python/issues/181)) ([14fc183](https://github.com/cloudquery/plugin-sdk-python/commit/14fc18338f7cfeb3cb825c837167384e4e059623))
* **deps:** Update dependency pytest to v8.2.1 ([#177](https://github.com/cloudquery/plugin-sdk-python/issues/177)) ([7a9d626](https://github.com/cloudquery/plugin-sdk-python/commit/7a9d6264dd6cba538701d026930b057699f9aa49))
* **deps:** Update dependency python-dateutil to v2.9.0.post0 ([#182](https://github.com/cloudquery/plugin-sdk-python/issues/182)) ([b03fe3d](https://github.com/cloudquery/plugin-sdk-python/commit/b03fe3d832be634bae7756cc4ca61dd90249b3e4))

## [0.1.24](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.23...v0.1.24) (2024-05-24)


### Bug Fixes

* Set spec to `b"{}"` on empty input ([#174](https://github.com/cloudquery/plugin-sdk-python/issues/174)) ([3f46922](https://github.com/cloudquery/plugin-sdk-python/commit/3f469227003f0df101df36724bfc6019411b9bf0))

## [0.1.23](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.22...v0.1.23) (2024-05-17)


### Features

* Log resource when exception occurs to aid debugging ([#172](https://github.com/cloudquery/plugin-sdk-python/issues/172)) ([6403290](https://github.com/cloudquery/plugin-sdk-python/commit/6403290dd15da5190e85930f2738a7d27da4c3db))

## [0.1.22](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.21...v0.1.22) (2024-05-07)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.27 ([#169](https://github.com/cloudquery/plugin-sdk-python/issues/169)) ([cf4668d](https://github.com/cloudquery/plugin-sdk-python/commit/cf4668dc7916ba8497f06faaeb2cdfbebc849db1))
* Revert "fix(deps): Update dependency python-dateutil to v2.9.0.post0 ([#167](https://github.com/cloudquery/plugin-sdk-python/issues/167))" ([#171](https://github.com/cloudquery/plugin-sdk-python/issues/171)) ([6d471e8](https://github.com/cloudquery/plugin-sdk-python/commit/6d471e8952322e2e323feab5cd78861caf5c31eb))

## [0.1.21](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.20...v0.1.21) (2024-05-06)


### Bug Fixes

* **deps:** Update dependency black to v24.4.2 ([#162](https://github.com/cloudquery/plugin-sdk-python/issues/162)) ([0b5b482](https://github.com/cloudquery/plugin-sdk-python/commit/0b5b482c22c8a7bf352597a25606c21538dfa0c2))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.26 ([#168](https://github.com/cloudquery/plugin-sdk-python/issues/168)) ([07c0435](https://github.com/cloudquery/plugin-sdk-python/commit/07c043597d3c2afb018dc1a08b16ba8e90be0ff8))
* **deps:** Update dependency exceptiongroup to v1.2.1 ([#159](https://github.com/cloudquery/plugin-sdk-python/issues/159)) ([21c5de7](https://github.com/cloudquery/plugin-sdk-python/commit/21c5de734617f13b747ef8e4ae8bfb94c5b0fe25))
* **deps:** Update dependency grpcio to v1.63.0 ([#163](https://github.com/cloudquery/plugin-sdk-python/issues/163)) ([531c4b8](https://github.com/cloudquery/plugin-sdk-python/commit/531c4b884a9d34da872518dcbb036418240fab03))
* **deps:** Update dependency grpcio-tools to v1.63.0 ([#164](https://github.com/cloudquery/plugin-sdk-python/issues/164)) ([4ceb7ae](https://github.com/cloudquery/plugin-sdk-python/commit/4ceb7ae30861d538ef835a62861ed8ad91a97da7))
* **deps:** Update dependency pandas to v2.2.2 ([#160](https://github.com/cloudquery/plugin-sdk-python/issues/160)) ([0cc0fc0](https://github.com/cloudquery/plugin-sdk-python/commit/0cc0fc02a0c9616deb113ad3ac2e39d80b94d13a))
* **deps:** Update dependency pluggy to v1.5.0 ([#165](https://github.com/cloudquery/plugin-sdk-python/issues/165)) ([c9c3b93](https://github.com/cloudquery/plugin-sdk-python/commit/c9c3b933583fb3992970cc46ffa42c2cb89dcedd))
* **deps:** Update dependency pytest to v8.2.0 ([#166](https://github.com/cloudquery/plugin-sdk-python/issues/166)) ([85c29c0](https://github.com/cloudquery/plugin-sdk-python/commit/85c29c060e49d4f6fc1de2b3a0391a82a5a52970))
* **deps:** Update dependency python-dateutil to v2.9.0.post0 ([#167](https://github.com/cloudquery/plugin-sdk-python/issues/167)) ([fbf5de1](https://github.com/cloudquery/plugin-sdk-python/commit/fbf5de12b0a86774053ac5529a569428d282ed65))

## [0.1.20](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.19...v0.1.20) (2024-04-01)


### Bug Fixes

* Revert https://github.com/cloudquery/plugin-sdk-python/pull/151 ([#157](https://github.com/cloudquery/plugin-sdk-python/issues/157)) ([e7d4547](https://github.com/cloudquery/plugin-sdk-python/commit/e7d45473f5821644e9d3557490860635883f8e73))

## [0.1.19](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.18...v0.1.19) (2024-04-01)


### Bug Fixes

* **deps:** Update dependency packaging to v24 ([#152](https://github.com/cloudquery/plugin-sdk-python/issues/152)) ([484cd03](https://github.com/cloudquery/plugin-sdk-python/commit/484cd03b1d22e0b2321c49ea3cfd09e0b196d9bd))
* **deps:** Update dependency pytz to v2024 ([#154](https://github.com/cloudquery/plugin-sdk-python/issues/154)) ([17081b1](https://github.com/cloudquery/plugin-sdk-python/commit/17081b157a9af4c5c9d3f3297ea08007a9f3300b))

## [0.1.18](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.17...v0.1.18) (2024-04-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.25 ([#155](https://github.com/cloudquery/plugin-sdk-python/issues/155)) ([7d9a39c](https://github.com/cloudquery/plugin-sdk-python/commit/7d9a39c2937c70a641a6321dddf5a3a6cf5e09b8))
* **deps:** Update dependency grpcio to v1.62.1 ([#146](https://github.com/cloudquery/plugin-sdk-python/issues/146)) ([d0a14ac](https://github.com/cloudquery/plugin-sdk-python/commit/d0a14ac3131c04eb1ca37dabe7bf912fcd348237))
* **deps:** Update dependency grpcio-tools to v1.62.1 ([#147](https://github.com/cloudquery/plugin-sdk-python/issues/147)) ([15e58eb](https://github.com/cloudquery/plugin-sdk-python/commit/15e58eb0f1d565e93c1d932b65424b3ff51c1f85))
* **deps:** Update dependency pyarrow to v15.0.2 ([#149](https://github.com/cloudquery/plugin-sdk-python/issues/149)) ([c37fd64](https://github.com/cloudquery/plugin-sdk-python/commit/c37fd6457dd9afe28939f57c53a28f4958a14df5))
* **deps:** Update dependency pytest to v8.1.1 ([#150](https://github.com/cloudquery/plugin-sdk-python/issues/150)) ([986eced](https://github.com/cloudquery/plugin-sdk-python/commit/986ecedf4382e85e8befe7fc4007f6c78c6117f5))
* **deps:** Update dependency python-dateutil to v2.9.0.post0 ([#151](https://github.com/cloudquery/plugin-sdk-python/issues/151)) ([b4c83e9](https://github.com/cloudquery/plugin-sdk-python/commit/b4c83e9ba4140a82b8805266c22d3d6d83ac83a3))

## [0.1.17](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.16...v0.1.17) (2024-03-20)


### Bug Fixes

* **deps:** Update dependency black to v24.3.0 ([#144](https://github.com/cloudquery/plugin-sdk-python/issues/144)) ([6dd4cd1](https://github.com/cloudquery/plugin-sdk-python/commit/6dd4cd1ee912a4721b804ec9d327413678c3d23a))

## [0.1.16](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.15...v0.1.16) (2024-03-11)


### Bug Fixes

* Exception Handling ([#141](https://github.com/cloudquery/plugin-sdk-python/issues/141)) ([afba5db](https://github.com/cloudquery/plugin-sdk-python/commit/afba5db9a8c536983c99e3b43da4a818cdbd8ff2))

## [0.1.15](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.14...v0.1.15) (2024-03-01)


### Bug Fixes

* **deps:** Update dependency black to v24.2.0 ([#136](https://github.com/cloudquery/plugin-sdk-python/issues/136)) ([a8cd1ae](https://github.com/cloudquery/plugin-sdk-python/commit/a8cd1ae1bac7949542adae8d80bef45541725ec3))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.24 ([#140](https://github.com/cloudquery/plugin-sdk-python/issues/140)) ([cbd8d2e](https://github.com/cloudquery/plugin-sdk-python/commit/cbd8d2ef4567f1c8b426c5aee922b88a142a5f8f))
* **deps:** Update dependency grpcio to v1.62.0 ([#137](https://github.com/cloudquery/plugin-sdk-python/issues/137)) ([0004bcf](https://github.com/cloudquery/plugin-sdk-python/commit/0004bcf94e40db4587b330125609db9f7849cf75))
* **deps:** Update dependency grpcio-tools to v1.62.0 ([#138](https://github.com/cloudquery/plugin-sdk-python/issues/138)) ([0f9a10d](https://github.com/cloudquery/plugin-sdk-python/commit/0f9a10dab6bcb939c698c374f68af931606d618d))
* **deps:** Update dependency MarkupSafe to v2.1.5 ([#131](https://github.com/cloudquery/plugin-sdk-python/issues/131)) ([289a7bd](https://github.com/cloudquery/plugin-sdk-python/commit/289a7bddf664af292ae048c72e42e595b9f45c59))
* **deps:** Update dependency numpy to v1.26.4 ([#132](https://github.com/cloudquery/plugin-sdk-python/issues/132)) ([ce27605](https://github.com/cloudquery/plugin-sdk-python/commit/ce276058895488c1b3a81fef89115479c95ea530))
* **deps:** Update dependency pandas to v2.2.1 ([#134](https://github.com/cloudquery/plugin-sdk-python/issues/134)) ([b973bf8](https://github.com/cloudquery/plugin-sdk-python/commit/b973bf8ba16ca8a9bab6c5eea4b56aa2158d6c76))
* **deps:** Update dependency protobuf to v4.25.3 ([#135](https://github.com/cloudquery/plugin-sdk-python/issues/135)) ([8e6c12e](https://github.com/cloudquery/plugin-sdk-python/commit/8e6c12eafa9464a18cf85b27ceed6bbda5f6ca64))

## [0.1.14](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.13...v0.1.14) (2024-02-12)


### Features

* Implement `GetSpecSchema` plugin gRPC call ([#130](https://github.com/cloudquery/plugin-sdk-python/issues/130)) ([35c981c](https://github.com/cloudquery/plugin-sdk-python/commit/35c981c6c57247d210b4e8513cbb45caf6659177))


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.23 ([#125](https://github.com/cloudquery/plugin-sdk-python/issues/125)) ([5d1a1d7](https://github.com/cloudquery/plugin-sdk-python/commit/5d1a1d7d98ec88607695a6454085317f32df6abd))
* **deps:** Update dependency pyarrow to v15 ([#126](https://github.com/cloudquery/plugin-sdk-python/issues/126)) ([541e9ca](https://github.com/cloudquery/plugin-sdk-python/commit/541e9ca6748d327a9a4f5117ee49695e0f8bb464))

## [0.1.13](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.12...v0.1.13) (2024-02-01)


### Bug Fixes

* **deps:** Update dependency black to v24 ([#123](https://github.com/cloudquery/plugin-sdk-python/issues/123)) ([e1b23d1](https://github.com/cloudquery/plugin-sdk-python/commit/e1b23d1eded0b79c96c1efafb6a375b298bbb804))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.22 ([#124](https://github.com/cloudquery/plugin-sdk-python/issues/124)) ([4f9be1b](https://github.com/cloudquery/plugin-sdk-python/commit/4f9be1b312994aa5616a22393f04d1b3a2270442))
* **deps:** Update dependency Jinja2 to v3.1.3 ([#115](https://github.com/cloudquery/plugin-sdk-python/issues/115)) ([76cfae9](https://github.com/cloudquery/plugin-sdk-python/commit/76cfae9aafbacbe42b0dec9b6d9fd5cc043e9165))
* **deps:** Update dependency MarkupSafe to v2.1.4 ([#116](https://github.com/cloudquery/plugin-sdk-python/issues/116)) ([2d6eb79](https://github.com/cloudquery/plugin-sdk-python/commit/2d6eb795f401f81b1706fa9c9cddc834acf1dbc3))
* **deps:** Update dependency numpy to v1.26.3 ([#118](https://github.com/cloudquery/plugin-sdk-python/issues/118)) ([8bc822f](https://github.com/cloudquery/plugin-sdk-python/commit/8bc822f9b16f27126d1ec32d2f15b9b17bb78afb))
* **deps:** Update dependency pandas to v2.2.0 ([#120](https://github.com/cloudquery/plugin-sdk-python/issues/120)) ([b6c82e9](https://github.com/cloudquery/plugin-sdk-python/commit/b6c82e98ad6a30578b39eba113dcfb1de77b3319))
* **deps:** Update dependency pluggy to v1.4.0 ([#121](https://github.com/cloudquery/plugin-sdk-python/issues/121)) ([50d44e6](https://github.com/cloudquery/plugin-sdk-python/commit/50d44e690d37e5f29789d4d410c3d54493e0b9db))
* **deps:** Update dependency protobuf to v4.25.2 ([#119](https://github.com/cloudquery/plugin-sdk-python/issues/119)) ([a907a5d](https://github.com/cloudquery/plugin-sdk-python/commit/a907a5d55ba57a9159e928509aa671eb7c7b4b2c))
* **deps:** Update dependency pytz to v2023.4 ([#122](https://github.com/cloudquery/plugin-sdk-python/issues/122)) ([8eed670](https://github.com/cloudquery/plugin-sdk-python/commit/8eed6702fdba75b3d1522924f0c6cb41a1d4cf48))

## [0.1.12](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.11...v0.1.12) (2024-01-03)


### Bug Fixes

* Rename docker registry host ([#113](https://github.com/cloudquery/plugin-sdk-python/issues/113)) ([b783921](https://github.com/cloudquery/plugin-sdk-python/commit/b783921b1439252797b55dcc2f16a26cb65d7f7b))

## [0.1.11](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.10...v0.1.11) (2024-01-02)


### Bug Fixes

* **deps:** Update dependency black to v23.12.1 ([#103](https://github.com/cloudquery/plugin-sdk-python/issues/103)) ([abfd215](https://github.com/cloudquery/plugin-sdk-python/commit/abfd215f2be7fb63154d0cd7114ae9fbb19eaa73))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.21 ([#111](https://github.com/cloudquery/plugin-sdk-python/issues/111)) ([94eadd1](https://github.com/cloudquery/plugin-sdk-python/commit/94eadd1041d036518812db4202022104a4200169))
* **deps:** Update dependency pyarrow to v14.0.2 ([#104](https://github.com/cloudquery/plugin-sdk-python/issues/104)) ([3e16d15](https://github.com/cloudquery/plugin-sdk-python/commit/3e16d15f9b959b83ae12640d207bfa98f3c3a815))
* **deps:** Update dependency pytest to v7.4.4 ([#106](https://github.com/cloudquery/plugin-sdk-python/issues/106)) ([230e6fd](https://github.com/cloudquery/plugin-sdk-python/commit/230e6fd72c122e2579886aa09f148535d486105d))
* **deps:** Update dependency structlog to v23.3.0 ([#107](https://github.com/cloudquery/plugin-sdk-python/issues/107)) ([b210f6b](https://github.com/cloudquery/plugin-sdk-python/commit/b210f6b7d0a3c34746fbca236dbd449e26dccfb6))
* **deps:** Update dependency tzdata to v2023.4 ([#108](https://github.com/cloudquery/plugin-sdk-python/issues/108)) ([870fd60](https://github.com/cloudquery/plugin-sdk-python/commit/870fd606a51fdc5ceb7a9b516a448e95bf5a56b2))
* **deps:** Update python Docker tag to v3.12 ([#109](https://github.com/cloudquery/plugin-sdk-python/issues/109)) ([79f40a1](https://github.com/cloudquery/plugin-sdk-python/commit/79f40a1bc00df9c20e3635897361b990dbc9b0bb))

## [0.1.10](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.9...v0.1.10) (2023-12-29)


### Bug Fixes

* Add --license placeholder for future use ([#101](https://github.com/cloudquery/plugin-sdk-python/issues/101)) ([22d4c60](https://github.com/cloudquery/plugin-sdk-python/commit/22d4c605a97470d90ccc36f1789968b4ed7e2ec4))

## [0.1.9](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.8...v0.1.9) (2023-12-18)


### Features

* Add package command ([#84](https://github.com/cloudquery/plugin-sdk-python/issues/84)) ([69bd71d](https://github.com/cloudquery/plugin-sdk-python/commit/69bd71df90d038ace8bcb1352312604a22f61712))


### Bug Fixes

* **deps:** Update dependency black to v23.11.0 ([#90](https://github.com/cloudquery/plugin-sdk-python/issues/90)) ([a9bb395](https://github.com/cloudquery/plugin-sdk-python/commit/a9bb395a786211589d66acfc63363180b09daba3))
* **deps:** Update dependency black to v23.12.0 ([#95](https://github.com/cloudquery/plugin-sdk-python/issues/95)) ([1fa9e2c](https://github.com/cloudquery/plugin-sdk-python/commit/1fa9e2c8eeb1bc00479b771a7c7df64d919e225e))
* **deps:** Update dependency exceptiongroup to v1.2.0 ([#91](https://github.com/cloudquery/plugin-sdk-python/issues/91)) ([2a59001](https://github.com/cloudquery/plugin-sdk-python/commit/2a59001197e78433373ea41e8bbf32246f64ad74))
* **deps:** Update dependency grpcio to v1.59.3 ([#85](https://github.com/cloudquery/plugin-sdk-python/issues/85)) ([4512f59](https://github.com/cloudquery/plugin-sdk-python/commit/4512f597da73ea2ef1810745db6da9f82cc4c799))
* **deps:** Update dependency grpcio to v1.60.0 ([#96](https://github.com/cloudquery/plugin-sdk-python/issues/96)) ([4592007](https://github.com/cloudquery/plugin-sdk-python/commit/459200783b553b6826609ecee139f8316231a163))
* **deps:** Update dependency grpcio-tools to v1.59.3 ([#86](https://github.com/cloudquery/plugin-sdk-python/issues/86)) ([e8eeb7c](https://github.com/cloudquery/plugin-sdk-python/commit/e8eeb7cf1acba4136a33bb6ea2dd434f9780cf13))
* **deps:** Update dependency grpcio-tools to v1.60.0 ([#97](https://github.com/cloudquery/plugin-sdk-python/issues/97)) ([2ffd88b](https://github.com/cloudquery/plugin-sdk-python/commit/2ffd88bff03cb9f91af076f09fd139679de9f890))
* **deps:** Update dependency numpy to v1.26.2 ([#88](https://github.com/cloudquery/plugin-sdk-python/issues/88)) ([5f8f469](https://github.com/cloudquery/plugin-sdk-python/commit/5f8f4694306dea4bb305a341fcbac8803b0975d1))
* **deps:** Update dependency pandas to v2.1.3 ([#89](https://github.com/cloudquery/plugin-sdk-python/issues/89)) ([1a7eaf6](https://github.com/cloudquery/plugin-sdk-python/commit/1a7eaf60f7073e7fdd5213368752d433d6c4c252))
* **deps:** Update dependency pandas to v2.1.4 ([#94](https://github.com/cloudquery/plugin-sdk-python/issues/94)) ([f90efc3](https://github.com/cloudquery/plugin-sdk-python/commit/f90efc35441755fb44314d62523fd9b0e049e29f))
* **deps:** Update dependency protobuf to v4.25.1 ([#92](https://github.com/cloudquery/plugin-sdk-python/issues/92)) ([cb9105e](https://github.com/cloudquery/plugin-sdk-python/commit/cb9105e1a36373a7c68c06ef0e43063afe537369))
* **deps:** Update dependency structlog to v23.2.0 ([#93](https://github.com/cloudquery/plugin-sdk-python/issues/93)) ([350f2d6](https://github.com/cloudquery/plugin-sdk-python/commit/350f2d698fea76c3a0d1860339fcaa561f038cda))

## [0.1.8](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.7...v0.1.8) (2023-11-10)


### Bug Fixes

* **deps:** Update `pyarrow` to `v14.0.1` [SECURITY] ([#83](https://github.com/cloudquery/plugin-sdk-python/issues/83)) ([36f52e3](https://github.com/cloudquery/plugin-sdk-python/commit/36f52e376f3bdbd3f201e94d6ebe067a975d6fd5))
* **deps:** Update dependency black to v23.10.1 ([#80](https://github.com/cloudquery/plugin-sdk-python/issues/80)) ([e096751](https://github.com/cloudquery/plugin-sdk-python/commit/e096751e4053a8a3183ab8d3b6cc38a93c196308))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.20 ([#82](https://github.com/cloudquery/plugin-sdk-python/issues/82)) ([ea4b0b0](https://github.com/cloudquery/plugin-sdk-python/commit/ea4b0b00ec6af6b13f241121584b3d40568277e9))
* **deps:** Update dependency grpcio to v1.59.2 ([#73](https://github.com/cloudquery/plugin-sdk-python/issues/73)) ([d0775b0](https://github.com/cloudquery/plugin-sdk-python/commit/d0775b0e7fc82b4b31909e0cef35731de771eb16))
* **deps:** Update dependency grpcio-tools to v1.59.2 ([#74](https://github.com/cloudquery/plugin-sdk-python/issues/74)) ([8626aa2](https://github.com/cloudquery/plugin-sdk-python/commit/8626aa2c2c6d828aab33182cbdcc0ddd37cb0370))
* **deps:** Update dependency numpy to v1.26.1 ([#76](https://github.com/cloudquery/plugin-sdk-python/issues/76)) ([3a3a2be](https://github.com/cloudquery/plugin-sdk-python/commit/3a3a2be441aa07762979399a3b463275092b697b))
* **deps:** Update dependency packaging to v23.2 ([#81](https://github.com/cloudquery/plugin-sdk-python/issues/81)) ([956db38](https://github.com/cloudquery/plugin-sdk-python/commit/956db38fab9cd1f43f7d27dbb887f8d58d1ee384))
* **deps:** Update dependency pandas to v2.1.2 ([#77](https://github.com/cloudquery/plugin-sdk-python/issues/77)) ([1e3d7da](https://github.com/cloudquery/plugin-sdk-python/commit/1e3d7da7128c3f798065df12ed0370cb78d3aa8e))
* **deps:** Update dependency protobuf to v4.24.4 ([#78](https://github.com/cloudquery/plugin-sdk-python/issues/78)) ([8c68799](https://github.com/cloudquery/plugin-sdk-python/commit/8c68799125c0bb6ebc3ddb14194b6286970d802c))
* **deps:** Update dependency pytest to v7.4.3 ([#79](https://github.com/cloudquery/plugin-sdk-python/issues/79)) ([2bda782](https://github.com/cloudquery/plugin-sdk-python/commit/2bda7828fedcb7ce9e6da8811c99b649f2f38f7c))

## [0.1.7](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.6...v0.1.7) (2023-10-23)


### Bug Fixes

* **deps:** Update dependency pyarrow to v13 ([#53](https://github.com/cloudquery/plugin-sdk-python/issues/53)) ([55bed05](https://github.com/cloudquery/plugin-sdk-python/commit/55bed05df36c75dc9972b445e4bb21ef0321329c))
* Properly handle `uuid.UUID` values in scalars ([#70](https://github.com/cloudquery/plugin-sdk-python/issues/70)), closes (https://github.com/cloudquery/cloudquery/issues/14825) ([1fc0cf7](https://github.com/cloudquery/plugin-sdk-python/commit/1fc0cf7535138d5b8c4e00b39d6863ce0f6bf51a))

## [0.1.6](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.5...v0.1.6) (2023-10-12)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.18 ([#68](https://github.com/cloudquery/plugin-sdk-python/issues/68)) ([7d4d8fb](https://github.com/cloudquery/plugin-sdk-python/commit/7d4d8fb6e802de67e53870a4b38547e0fc9821b9))

## [0.1.5](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.4...v0.1.5) (2023-10-09)


### Bug Fixes

* Clean up and standardize: ([0a14d5d](https://github.com/cloudquery/plugin-sdk-python/commit/0a14d5dc5eabe54ce654c23263acf4471a093ce7))

## [0.1.4](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.3...v0.1.4) (2023-10-02)


### Bug Fixes

* **deps:** Update dependency black to v23.9.1 ([#61](https://github.com/cloudquery/plugin-sdk-python/issues/61)) ([591c1bc](https://github.com/cloudquery/plugin-sdk-python/commit/591c1bcc1a7081c5acc2faf9be585f2a0e39481f))
* **deps:** Update dependency cloudquery-plugin-pb to v0.0.17 ([#65](https://github.com/cloudquery/plugin-sdk-python/issues/65)) ([3cabe7c](https://github.com/cloudquery/plugin-sdk-python/commit/3cabe7cf7bdb1db14d16bfe650d98e9989078c03))
* **deps:** Update dependency grpcio to v1.59.0 ([#62](https://github.com/cloudquery/plugin-sdk-python/issues/62)) ([5505f10](https://github.com/cloudquery/plugin-sdk-python/commit/5505f10974b1e6d61128218ae103e78bd8f2cfd9))
* **deps:** Update dependency grpcio-tools to v1.59.0 ([#63](https://github.com/cloudquery/plugin-sdk-python/issues/63)) ([62541c9](https://github.com/cloudquery/plugin-sdk-python/commit/62541c95fc1857c74f797fa7534b4dad00ddbfea))
* **deps:** Update dependency numpy to v1.26.0 ([#64](https://github.com/cloudquery/plugin-sdk-python/issues/64)) ([ef59a20](https://github.com/cloudquery/plugin-sdk-python/commit/ef59a20219cc4e9525f5cb1e0a26850ad6687a92))
* **deps:** Update dependency pandas to v2.1.1 ([#56](https://github.com/cloudquery/plugin-sdk-python/issues/56)) ([4bc4ff9](https://github.com/cloudquery/plugin-sdk-python/commit/4bc4ff92814b77c0621f9d025fac40ad926bc465))
* **deps:** Update dependency protobuf to v4.24.3 ([#57](https://github.com/cloudquery/plugin-sdk-python/issues/57)) ([d877652](https://github.com/cloudquery/plugin-sdk-python/commit/d87765216a39325b38c8e0f2ebf0443fb84c5d30))
* **deps:** Update dependency pytest to v7.4.2 ([#59](https://github.com/cloudquery/plugin-sdk-python/issues/59)) ([50f66e8](https://github.com/cloudquery/plugin-sdk-python/commit/50f66e81ab111ca89499144fbc71a6afdf08f801))
* **deps:** Update dependency pytz to v2023.3.post1 ([#60](https://github.com/cloudquery/plugin-sdk-python/issues/60)) ([e14482a](https://github.com/cloudquery/plugin-sdk-python/commit/e14482ad6d090ded59c13d8380239dbfbc03c6fc))

## [0.1.3](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.2...v0.1.3) (2023-09-01)


### Bug Fixes

* **deps:** Update dependency cloudquery-plugin-pb to v0.0.16 ([#54](https://github.com/cloudquery/plugin-sdk-python/issues/54)) ([add9fa2](https://github.com/cloudquery/plugin-sdk-python/commit/add9fa2cf349f5ccebe4215bfef880748df0a6d0))

## [0.1.2](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.1...v0.1.2) (2023-09-01)


### Bug Fixes

* **deps:** Update dependency exceptiongroup to v1.1.3 ([#46](https://github.com/cloudquery/plugin-sdk-python/issues/46)) ([baf407d](https://github.com/cloudquery/plugin-sdk-python/commit/baf407d54fa547d4f1747fe8b06c65c8f72ea0f0))
* **deps:** Update dependency grpcio to v1.57.0 ([#47](https://github.com/cloudquery/plugin-sdk-python/issues/47)) ([d1795c7](https://github.com/cloudquery/plugin-sdk-python/commit/d1795c7c577fc459235e14f847d9f64c7ab71721))
* **deps:** Update dependency grpcio-tools to v1.57.0 ([#49](https://github.com/cloudquery/plugin-sdk-python/issues/49)) ([56651c3](https://github.com/cloudquery/plugin-sdk-python/commit/56651c3072bee4bd498cc0ce9bd4e084502b16e1))
* **deps:** Update dependency pandas to v2.1.0 ([#50](https://github.com/cloudquery/plugin-sdk-python/issues/50)) ([7c8e90c](https://github.com/cloudquery/plugin-sdk-python/commit/7c8e90cbb28311a5e05e3078f31d300a7db70c40))
* **deps:** Update dependency pluggy to v1.3.0 ([#51](https://github.com/cloudquery/plugin-sdk-python/issues/51)) ([8e6029c](https://github.com/cloudquery/plugin-sdk-python/commit/8e6029cab3efdd225e4e849756db35f5540373d9))
* **deps:** Update dependency protobuf to v4.24.2 ([#52](https://github.com/cloudquery/plugin-sdk-python/issues/52)) ([7a583bc](https://github.com/cloudquery/plugin-sdk-python/commit/7a583bc48d41d972552d0823dcaaa4f1b656c0c7))

## [0.1.1](https://github.com/cloudquery/plugin-sdk-python/compare/v0.1.0...v0.1.1) (2023-08-14)


### Bug Fixes

* Flatten tables in plugin server getTables call ([#41](https://github.com/cloudquery/plugin-sdk-python/issues/41)) ([37b7bf2](https://github.com/cloudquery/plugin-sdk-python/commit/37b7bf2464d807f33e7e39e96bcb6a1aa68e4e39))

## [0.1.0](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.11...v0.1.0) (2023-08-14)


### ⚠ BREAKING CHANGES

* Remove docs generation ([#36](https://github.com/cloudquery/plugin-sdk-python/issues/36))

### Features

* Remove docs generation ([#36](https://github.com/cloudquery/plugin-sdk-python/issues/36)) ([a72df48](https://github.com/cloudquery/plugin-sdk-python/commit/a72df48f3b44dc48fca9707b7937748b0dc77b10))


### Bug Fixes

* Add missing metadata fields ([#40](https://github.com/cloudquery/plugin-sdk-python/issues/40)) ([0003c40](https://github.com/cloudquery/plugin-sdk-python/commit/0003c405cac2c57c8d436499e8ba576ab5d04f3b))
* Fix filter_dfs to be recursive, add support for skip_dependent_tables ([#39](https://github.com/cloudquery/plugin-sdk-python/issues/39)) ([149c699](https://github.com/cloudquery/plugin-sdk-python/commit/149c69974c1fd36d7f41ed36e6b545352b29ce5b))

## [0.0.11](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.10...v0.0.11) (2023-08-08)


### Bug Fixes

* **plugin-tables:** Add missing `skip_dependent_tables` ([#33](https://github.com/cloudquery/plugin-sdk-python/issues/33)) ([a592763](https://github.com/cloudquery/plugin-sdk-python/commit/a5927636505c5d6a36591d4592664a396f07f76c))

## [0.0.10](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.9...v0.0.10) (2023-08-02)


### Bug Fixes

* Fix generate docs command ([#30](https://github.com/cloudquery/plugin-sdk-python/issues/30)) ([11cfb94](https://github.com/cloudquery/plugin-sdk-python/commit/11cfb94266a9e66880a10e37db8e9efb15ce9721))

## [0.0.9](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.8...v0.0.9) (2023-08-02)


### Features

* Add override_columns to openapi transformer ([#22](https://github.com/cloudquery/plugin-sdk-python/issues/22)) ([a53bb0e](https://github.com/cloudquery/plugin-sdk-python/commit/a53bb0e0e1eda99705fc96c0c7d0ac79e814a8d7))
* Wire logging with cli flags ([#26](https://github.com/cloudquery/plugin-sdk-python/issues/26)) ([106781b](https://github.com/cloudquery/plugin-sdk-python/commit/106781b0ddfa5d5be77890fc0f9b3fe1cee10848))


### Bug Fixes

* Add better logging for scheduler ([#24](https://github.com/cloudquery/plugin-sdk-python/issues/24)) ([505f94b](https://github.com/cloudquery/plugin-sdk-python/commit/505f94bf67f9835cc3463df854943c6f00c2d281))
* Add more command-line args, use standard logging ([#29](https://github.com/cloudquery/plugin-sdk-python/issues/29)) ([5d52af9](https://github.com/cloudquery/plugin-sdk-python/commit/5d52af99cb98906faee1485ea10edf05c09155e5))
* Emit migrate messages for child relations ([#21](https://github.com/cloudquery/plugin-sdk-python/issues/21)) ([536e163](https://github.com/cloudquery/plugin-sdk-python/commit/536e16303a0ac18f37a468d9e2b97b4438bc596e))
* Fix column resolver resource set ([#23](https://github.com/cloudquery/plugin-sdk-python/issues/23)) ([9936ced](https://github.com/cloudquery/plugin-sdk-python/commit/9936ced487ba387c21385c372f163557bd46ba69))
* Fix exception logging ([#18](https://github.com/cloudquery/plugin-sdk-python/issues/18)) ([2a5996b](https://github.com/cloudquery/plugin-sdk-python/commit/2a5996b553e9cbb4b1e8dc95d22872a866d32c8b))
* Fix extension type definitions ([#20](https://github.com/cloudquery/plugin-sdk-python/issues/20)) ([146c549](https://github.com/cloudquery/plugin-sdk-python/commit/146c5498cb1ecf54a55bb5a60ce2cb0a0228c2ed))
* Fix JSON type handling ([#19](https://github.com/cloudquery/plugin-sdk-python/issues/19)) ([c0cdf55](https://github.com/cloudquery/plugin-sdk-python/commit/c0cdf55a49ebbb1c8ed51022d4a5910f51378e74))
* Fix race in scheduler ([#25](https://github.com/cloudquery/plugin-sdk-python/issues/25)) ([17fee27](https://github.com/cloudquery/plugin-sdk-python/commit/17fee278f05449584c6a781f6560c7f5faf431c6))
* Log error on table resolver exception/error ([#16](https://github.com/cloudquery/plugin-sdk-python/issues/16)) ([a1b07e8](https://github.com/cloudquery/plugin-sdk-python/commit/a1b07e8624a335c7ffc37f58913ec103305fd46a))

## [0.0.8](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.7...v0.0.8) (2023-08-01)


### Bug Fixes

* **deps:** Update dependency numpy to v1.25.2 ([#11](https://github.com/cloudquery/plugin-sdk-python/issues/11)) ([0d05fc8](https://github.com/cloudquery/plugin-sdk-python/commit/0d05fc8205c9d6f2c35b82647babef25dfd550c5))
* Fix JSON and UUID type checking, add JSON test, consolidate setup.py ([#14](https://github.com/cloudquery/plugin-sdk-python/issues/14)) ([7927d1a](https://github.com/cloudquery/plugin-sdk-python/commit/7927d1aa4ca0f34252e7bfcccacc92d4a0975d46))
* Remove resolver() from schema.Table ([#15](https://github.com/cloudquery/plugin-sdk-python/issues/15)) ([c61a774](https://github.com/cloudquery/plugin-sdk-python/commit/c61a7741a8a8c6d88e10cc91b15b41e5b83bccf0))
* SyncMigrateTableMessage should have the `pa.Schema` argument named as "table" ([#13](https://github.com/cloudquery/plugin-sdk-python/issues/13)) ([a50f0e7](https://github.com/cloudquery/plugin-sdk-python/commit/a50f0e7a82b314a870f8195278ebe2bf9eb5442a))

## [0.0.7](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.6...v0.0.7) (2023-07-29)


### Features

* Scalar things ([#5](https://github.com/cloudquery/plugin-sdk-python/issues/5)) ([3148c6c](https://github.com/cloudquery/plugin-sdk-python/commit/3148c6ce70c19cda24e357e2b274c0e4130b05eb))
* Update openapi transformers ([15923e0](https://github.com/cloudquery/plugin-sdk-python/commit/15923e0d4924defae5ca2023a4cf08132af775fd))


### Bug Fixes

* Add write support for roundtrip test ([4f3545b](https://github.com/cloudquery/plugin-sdk-python/commit/4f3545b6a1418625f472c750b3ec24525810c3c1))

## [0.0.6](https://github.com/cloudquery/plugin-sdk-python/compare/v0.0.5...v0.0.6) (2023-07-28)


### Features

* Add minimal openapi transformer ([083b9ff](https://github.com/cloudquery/plugin-sdk-python/commit/083b9ff863979f8c6410df8e6980f76a53a71bb9))


### Bug Fixes

* Pytest to run all tests ([#4](https://github.com/cloudquery/plugin-sdk-python/issues/4)) ([1eb5c7f](https://github.com/cloudquery/plugin-sdk-python/commit/1eb5c7fb91e623fa9ab0bb187e4dddab824e8b08))

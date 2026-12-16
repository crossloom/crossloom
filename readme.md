<div align="center">

<img src="asset/logo.svg" alt="crossloom logo" width="125">

<a href="https://count.owenewans.org/crossloom/crossloom?plain&notitle"><img src="https://count.owenewans.org/crossloom/crossloom?plain&notitle" alt="repository stats"></a>

</div>

## install

requires go 1.27 or newer:

```sh
go tool mage -d build
TAGS=with_tun go tool mage -d build
```

## usage

```sh
./bin/crossloom keygen
./bin/crossloom check config.yaml
./bin/crossloom run config.yaml
```

see [man](man) for more

## license

[the unlicense](license)

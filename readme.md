<div align="center">

<img src="asset/logo.svg" alt="crossloom logo" width="125">

<a href="https://count.owenewans.org/crossloom/crossloom?plain&notitle"><img src="https://count.owenewans.org/crossloom/crossloom?plain&notitle" alt="repository stats"></a>

</div>

## features

- one ordered route list for every connection, first match wins, no match rejects
- stateless per-stream protocol: key, command and address, then raw tcp or framed udp
- transports are plug-ins that only have to deliver a reliable byte stream
- socks4, socks4a and socks5 inbound, http proxy with connect, forwarding and upgrades
- tun via gvisor netstack behind a build tag, with fake-ip dns, sniffing and route setup
- per-user rate limits, traffic quotas, expiry and connection caps, all off unless set
- json api for users, inbounds, outbounds, routes, connections, stats and live events
- reload on sighup or through the api, touching only what changed
- no built-in limits or filters: timeouts, caps and blocks exist only if configured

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

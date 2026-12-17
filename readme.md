<div align="center">

<img src="asset/logo.svg" alt="crossloom logo" width="125">

<a href="https://count.owenewans.org/crossloom/crossloom?plain&notitle"><img src="https://count.owenewans.org/crossloom/crossloom?plain&notitle" alt="repository stats"></a>

</div>

## what

a proxy core. tcp and udp come in through inbounds (socks, http, tun, crossloom), go through an ordered list of routes and leave through outbounds (direct, block, crossloom). between a client and a server the crossloom protocol runs over a pluggable transport. users, routes and connections are managed through a json api. build and configuration are in [man](man)

## road

- real transports: cronet, webrtc audio
- datagrams in transports, so udp stops riding the stream
- own tun stack instead of gvisor
- kernel driver

## license

[the unlicense](license)

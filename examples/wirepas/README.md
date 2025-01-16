# SMPWirepasTransport examples

Each of these can be run from the root of the repository:
```
python -m examples.wirepas.<EXAMPLE> <address>
```
e.g.
```
python -m examples.wirepas.helloworld <address>
```

All examples need Wirepas node address as an argument.

Examples use normal routing through `sink0` by default. To reach a low-latency
device through another sink, select the service and optionally enable
unacknowledged CSMA-CA with a hop limit of 1–15.

```sh
python -m examples.wirepas.helloworld 22 --sink-id sink1 --csma-hops 2
```

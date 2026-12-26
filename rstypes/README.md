# rstypes

**DO NOT USE IN PRODUCTION.**

rstypes holds the types that rsasync shares with networking and applications: owned buffers,
capacity, and time. It has no scheduler and no driver. An application uses these types through
rsasync.

Each minor version before 1.0 can change the API.

rstypes is a crate of [rsasync](https://github.com/loadingalias/rsasync).

License: Apache-2.0.

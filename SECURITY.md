# Security

## Reporting a vulnerability

Please don't open a public issue for a vulnerability. Report it in private with
[this form](https://github.com/tathankochi/packhorse/security/advisories/new), which is also behind
the button "Report a vulnerability" in the tab "Security" of this repository. Only you and the
maintainers can see the report.

Please write which version you use, what an attacker needs, and what they can do with it. A small
program that shows the problem helps most. When there is a fix, it is published together with a
description of the problem, which names you if you like.

Messages that are lost, come twice or come out of order are bugs like any other, unless someone can
cause them on purpose from outside. Please report them as
[issues](https://github.com/tathankochi/packhorse/issues).

## Supported versions

Fixes are made for the latest version.

## What to keep in mind

- Whoever can write to the queues of RabbitMQ or to the schema `packhorse` in the database can make
  your handlers do their work. Messages are not signed. Protect both like the data itself.
- Messages are stored as they are, in the database and in RabbitMQ, also in error queues and in the
  table `packhorse.dead`. Don't put anything into them that must not be stored there.
- Use `amqps://` for RabbitMQ and TLS for PostgreSQL when the network is not yours alone. TLS for
  PostgreSQL has to be switched on in `sqlx`, with a feature such as `tls-rustls`.

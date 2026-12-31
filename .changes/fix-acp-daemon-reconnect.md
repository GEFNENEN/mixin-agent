- Fixed ACP sessions staying permanently broken after a daemon restart: the ACP transport now reconnects and re-attaches its session so later prompts keep working, an in-flight turn fails with a typed `daemon_connection` error instead of a permanently closed link, and the ACP process exits after the reconnect window so the host can rebuild it.


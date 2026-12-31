- Fixed ACP sessions that stopped working after a daemon restart. New prompts wait for the session to reconnect; a lost in-flight turn reports a non-retryable `daemon_connection` error and is never replayed. Closing the host, cancelling a queued prompt, or closing the session no longer waits for the daemon to return. If recovery times out, ACP exits so the host can restart it.


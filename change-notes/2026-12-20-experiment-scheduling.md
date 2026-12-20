# Experiment scheduling

In the README, describe the experiment worker as sleeping until work arrives
or a deadline is due. Concurrent notifications share one wake. Assignment
revalidation keeps its jitter. Server retry delays hold network work while
local persistence and already sealed facts can proceed. Closing the client
still cancels outstanding calls and runs the final delivery pass.

The contributor test commands are unchanged. The scheduling tests use virtual
time to check idle clock reads, deadlines and delivery for both kinds of client.

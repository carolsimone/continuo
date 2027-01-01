# Where a node's time goes

A node took ten minutes last night, and it usually takes two. Did it wait for
continuo? Did it wait for Kubernetes? Or did the node's own work take longer?
continuo answers this for every attempt, in milliseconds.

An attempt is one try at a node's task. continuo splits the time of an attempt
into stages. Each stage is named after the system that spends it, and each
moment belongs to exactly one stage. So the stages of an attempt add up to its
whole time.

This page says:

- [where you see it](#where-you-see-it)
- [the eight stages](#the-eight-stages), and what makes each one long
- [how to read the numbers](#how-to-read-the-numbers), with an example
- [how to see whether a time is a usual one](#is-this-a-usual-time)
- [which nodes of a schedule take the most time](#which-nodes-take-the-most-time)
- [what you see while the node runs](#while-the-node-runs)
- [which queries an attempt sent](#the-queries-of-an-attempt)
- [what `no breakdown` means](#no-breakdown)
- [what continuo measures in the pod](#what-continuo-measures-in-the-pod), and
  what you can notice of it
- [what `unknown` means](#unknown), and when it happens
- [how a retried task looks](#a-task-with-more-than-one-attempt)
- [how exact the times are](#how-exact-the-times-are)

The same numbers can go to your own monitoring tool too:
see [node-telemetry-export.md](node-telemetry-export.md).

## Where you see it

**The run page.** Open a schedule: the **Run** tab shows its latest run. The
**Past runs** tab has the older ones. The address of the page names the run you chose,
so you can send the link to someone.

- The top of the page shows the run's **node time**: the time of all its nodes
  added up, and how much of it each system took: continuo, Kubernetes, the nodes'
  runtime and the warehouse. Each system has its share first, and its time after it:
  `Kubernetes 31% · 19m 46s` means that 31% of the node time went to Kubernetes.
  The times here are to the second. Nodes run in parallel, so the node time can be
  longer than the run.
- The list shows one bar per node, split by system. The legend above the list
  names the colours. All bars have the same scale, so the longest bar is the
  node that took longest.
- Click a node's row to see its attempts. The newest one is open: it lists each stage,
  the pod the attempt ran in and the machine the pod ran on. When the attempt has
  ended, it also shows the CPU time and the highest memory of the node's
  container, with [its memory limit](#how-close-to-the-memory-limit) beside it.
  Click another attempt to open it too.
- Click the line **warehouse time** of an attempt to see its queries: see
  [the queries of an attempt](#the-queries-of-an-attempt).
- Click a node's name, in the list or in the graph, to open the node page.

**The node page.** Its **History** tab shows the node's last 50 tasks: a chart with
one bar per run, and a list with the same bars. A row of the list opens in the same
way. The bars have one scale here too, so you can compare last night with the nights
before. The date of a row opens that run on its run page. Beside each number of an
attempt stands the node's median: see [is this a usual time?](#is-this-a-usual-time)

A run can build a view again that is not in its schedule, because it created again
the table that the view reads. Such a row says so under the name of the schedule, for
example `rebuild: dropped by the run of analytics.demo_orders_csv`.

**The Performance tab.** Open a schedule and click **Performance**: it shows how long
the schedule took the last times it ran to its end, and its nodes, the slowest first. See
[which nodes take the most time](#which-nodes-take-the-most-time).

**The command line.** `continuo run attempts <run-id>` prints the attempts of a
run with their stages. Add a task id to see one task. When an attempt has ended,
the command also prints the CPU time and the highest memory of the node's
container, with [its memory limit](#how-close-to-the-memory-limit) beside it, and
the node's queries added up per kind. `continuo run queries
<task-id> <attempt>` lists the queries one by one: see
[the queries of an attempt](#the-queries-of-an-attempt).

An attempt that still runs shows the stage it is in, and its time says
`so far`. The run page and the node page also show how the time of its runtime
splits up so far: see [while the node runs](#while-the-node-runs). On the command
line that time is one stage, **runtime**, until the attempt has ended. The three
stages it is made of, and the queries, come there when the attempt has ended.

continuo does not mark a node as slower than before. It shows the numbers and the
medians, and you judge them.

## The eight stages

The stages are in the order they happen. An attempt is dispatched when continuo
sends it off to run.

| Stage | Whose time | It starts when | It ends when | What makes it long |
|---|---|---|---|---|
| **continuo lease wait** | continuo | the task is ready | its first attempt is dispatched | Another run is writing the same node. Two runs never write one node at the same time. |
| **continuo wait** | continuo | the attempt is dispatched | its Kubernetes Job is created | The most Jobs that may run at once are running, so this one waits for its turn. Or the worker is not connected. |
| **Kubernetes wait** | Kubernetes | the Job is created | Kubernetes has given its pod a machine | No machine has enough free CPU or memory for the pod, or the cluster first has to add a machine. |
| **Kubernetes start** | Kubernetes | the pod has a machine | the pod's main container starts | The machine downloads the node's image, which takes longest the first time. The first steps of the pod, such as copying the node's files into it, count too. |
| **runtime start** | the node's runtime | the main container starts | the node's code starts | dbt reads a large project, or the Python runtime loads the script. |
| **warehouse time** | the warehouse | a query is sent | its answer is back; dbt's own queries count too, and time that several share counts once | A query reads or writes many rows, or the warehouse is busy. |
| **runtime work** | the node's runtime | the node's code starts | the runtime ends; queries do not count | A Python script computes a lot in the pod, or dbt needs long to turn the model's template into SQL. |
| **continuo end** | continuo | the node's runtime ends | continuo has recorded the end of the attempt | The log is large, or the bucket is slow: the worker saves the log before it reports the end. |

The node's runtime is what builds the node: dbt for a dbt node, continuo's
Python runtime for a Python node. The pages call these stages by its name:
`dbt start` and `dbt work`, or `Python start` and `Python work`. They say
`runtime` for the sum over many nodes, and for a node whose type continuo does
not know. The command line always says `runtime`.

A task that writes nothing, such as a test, has no **continuo lease wait**. An
attempt does not list a stage it never got to: when Kubernetes cannot download
the image, the attempt ends in **Kubernetes start**.

The nodes that wait for this one start only when **continuo end** is over.

## How to read the numbers

This attempt took 48.3 seconds:

| Stage | Time |
|---|---|
| continuo lease wait | 1.500s |
| continuo wait | 120ms |
| Kubernetes wait | 400ms |
| Kubernetes start | 2.980s |
| runtime start | 3.100s |
| warehouse time | 35.600s |
| runtime work | 3.300s |
| continuo end | 1.300s |
| **whole time** | **48.300s** |

Split by system, continuo took 2.920s, Kubernetes 3.380s, the runtime 6.400s
and the warehouse 35.600s. So the place to look is the node's queries, not its
script and not the cluster.

A page draws each stage where it happened in the whole time. The queries lie inside
the other two stages of the runtime: dbt sends some while it starts, and the rest
while it works. So **warehouse time** has a mark for each query, and **dbt start** and
**dbt work** have a hole where a query waited.

A `0ms` means that the stage took no time that continuo could measure: see
[how exact the times are](#how-exact-the-times-are). A `—` in the column of a
system means that the attempt never got to it.

## Is this a usual time?

A stage took 40 seconds. Is that much for this node? Open the node's page. It
answers in two ways.

**The chart** has one bar per run, the oldest at the left. Each bar is split by
system, so you see which part got longer. The dashed line is the median of the whole
time. Move the pointer over a bar to read its numbers. The dot under a bar has the
colour of the node's status in that run. A run that did not start the node has a dot
and no bar. That is so for a rerun or a rebase that took the node's result from an
earlier run.

**The median** stands beside each number of an attempt: beside the time of each
stage, the whole time, the CPU time and the highest memory. The median is the number
in the middle: half of the runs took less, and half took more. One very slow run does
not move it.

The medians are of the node's last 10 runs that succeeded:

- They are of the same operation as the list: runs, tests or builds. A full refresh
  counts as a run.
- When a run needed a second attempt, only the attempt that succeeded counts. The
  whole time of a run in the chart adds up all its attempts.
- continuo looks for the 10 runs among the node's last 50. A new node has fewer, and
  the page says how many.
- When some of the 10 runs do not have a number, its median says how many do:
  `6.100s (3 runs)`. For example, a node that moved to continuo's newest Python
  runtime three runs ago has the time of its queries for those three only.
- When no run has a number, the median of a stage and of the whole time shows as `—`,
  and the CPU time and the memory stand alone.

The **Nodes** tab of the home page shows a median too. That one is of the time the
node's container ran, without the time the node waited for continuo and for
Kubernetes. So it is shorter.

## How close to the memory limit?

Your admin sets how much memory a node's container may use: its **memory limit**. A
container that needs more is killed, and the attempt fails with the reason
`oom_killed`. continuo then runs the node again with twice the memory, and tells you
under the task which setting to change: see
[when a node needs more memory than it has](contracts.md#when-a-node-needs-more-memory-than-it-has).
So an attempt shows the highest memory its container used beside the
limit it had:

```text
memory peak 217.0 MiB of 1 GiB
```

- **Each attempt has its own limit.** An attempt after a memory kill has up to
  twice the limit of the one before, and each shows the one it ran with.
- **You see it while the node runs too:** `memory peak so far 217.0 MiB of 1 GiB`.
- **When the limit is not known, the highest memory stands alone.** That is so for an
  attempt that ran before continuo set or kept memory limits.
- **The median has no limit beside it**, since the runs it is of can have had
  different ones.
- **The number can be a little low.** continuo reads the memory once a second, so it
  misses a shorter peak.

`continuo run attempts` prints the same with `--human`. Without it, the two numbers
are `memory_peak_bytes` and `memory_limit_bytes`, in bytes.

Is an attempt near its limit? Ask your admin to raise it:
[Job sizes](../deploy/README.md#job-sizes) says how, for all projects or for yours
alone.

## Which nodes take the most time?

A schedule takes longer than you want. Which node should you work on, and is it the
node's queries, its own work, or the wait for a machine? Open the schedule and click
**Performance**. Choose the last 7, 14 or 30 runs under **Show**.

The tab is about complete runs: each one ran the schedule to its end, so every node of
the schedule succeeded.

- **A failed run and the reruns and rebases that finished it are one complete run.**
  Their times are added up, without the hours between them.
- **A failed run that nobody finished is not on the tab.** You find it under
  **Past runs**.
- **Only the nodes of the schedule count, and the seeds they read.** A run can also
  build views again that are not in the schedule. Their time is not in any number
  here, and when only such a view failed, the schedule still ran to its end.
- **A run that only tests or builds is left out.**

**Node time per run** has one bar per complete run, the oldest at the left. The bar is
its node time: the time of every attempt of the schedule's nodes, added up and split by
system. The dark line across it is its length, from its start to the end of the last
node. Nodes run in parallel, so the bar can be higher than the line. Move the pointer
over a bar to read its numbers, or go from bar to bar with the Tab key. The numbers
name the first run and how many came after it: `Cron run · 2 reruns`.

For example, a run of `daily` fails after 1 minute, its rerun fails after 2 minutes,
and the next rerun takes 3 minutes and succeeds. That is one bar, and its line is at
6 minutes.

**Nodes by median time** lists the nodes of the schedule, the one with the longest
median first. For each node you see:

- how many of these complete runs its medians are of: the ones in which an attempt of
  the node succeeded. Each gives one time, that of the latest attempt that succeeded.
- the median of its whole time
- the median time of each system. They do not add up to the median of the whole time,
  because each one is the middle of its own numbers.

For example, over the last 14 runs:

| Node | Medians of | Median total | continuo | Kubernetes | runtime | warehouse |
|---|---|---|---|---|---|---|
| `orders` | 14 of 14 runs | 48.300s | 2.920s | 3.380s | 6.400s | 35.600s |
| `load_rates` | 13 of 14 runs | 31.000s | 1.100s | 22.400s | 7.200s | 300ms |

`orders` spends most of its time in its queries. `load_rates` spends most of its time
waiting for Kubernetes, so a faster script would not help it much.

`6.400s (3 runs)` means that only three of the runs have that number, and
`41.000s (no breakdown, 2 runs)` that in two of them nobody told how the runtime
splits up: see [no breakdown](#no-breakdown). A `—` means that no run has the number.

The page does not say that a node got slower. Click a node to see its own runs side
by side.

## While the node runs

A node is slow right now. Is it waiting for the warehouse, or does it compute? Open
its page. Above its output you see the stages of the attempt so far, and the stage
it is in now. The page gets new numbers about once a second.

A line above the stages shows the attempt's **live numbers**:

- the memory the node's container uses now, and the highest so far, with
  [its memory limit](#how-close-to-the-memory-limit) beside it
- the CPU time the container used so far
- when continuo got these numbers
- the query the node waits for: its number, its kind, and how long it has run.

Under the line **warehouse time** is the list of queries. It is open, and a query
comes into it when it has ended. The slowest are first. Choose **As sent** to see
the newest query last.

The run page shows the same numbers for every node that runs, and gets new ones
every 5 seconds. So you see there too how much of the time went to the warehouse:
in the bar of each running node, and in the run's **node time**. Click the row of a
running node to see its stages, its live numbers and its output.

Good to know:

- **A Python node on runtime 0.22.0 names no running query.** That version tells
  of a query once it has ended. Until then the time of that query counts as
  **runtime work**. Runtime 0.23.0 or later names it.
- **A node on dbt v2 shows its memory and its CPU time only.** The same is true for
  a Python runtime older than 0.22.0. Their runtime stays one part, marked
  `no breakdown yet`: see [no breakdown](#no-breakdown).
- **Old numbers mean that no new ones came.** The line says when continuo got them
  (`read at`). When nothing new came for more than 10 seconds, for example because
  the worker lost its connection to continuo, the time since then is a part of its
  own, marked `no breakdown yet`.
- **continuo keeps only the newest numbers**, and deletes them an hour after the
  last ones. The final numbers come with the end of the attempt, and stay.

## The queries of an attempt

**On a page**, open an attempt and click its line **warehouse time**. One table
adds the queries up per kind: how many `SELECT`, `CREATE`, `INSERT` and so on, how
long they took and their rows. The other lists them one by one, the slowest
first. Choose **As sent** to see them in the order they were sent. An attempt that
sent no query has no list to open.

The list draws each query at its place between the first query and the last answer.
In front of it, in the colour of dbt, stands the time in which no query waited. So you
see when dbt or your script worked, and not the warehouse. Move the pointer over a part
to read what it is and how long it took: `dbt 661ms`, `INSERT 42ms`. A dashed line shows
where the model started. Take this small seed:

```text
                                   model starts
#  Kind    Sent at   Took   23.5s              24s                 24.5s
1  SELECT  23.465s  42ms   ██          ┊
2  SELECT  23.612s  23ms     ▒▒▒▒█     ┊
3  SELECT  23.675s  32ms          ▒█   ┊
4  COMMIT  23.727s   3ms             █ ┊
5  DROP    23.868s  19ms              ▒▒▒▒▒█
6  CREATE  23.907s   5ms               ┊    ▒█
7  INSERT  24.574s  42ms               ┊     ▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒██
8  COMMIT  24.673s  15ms               ┊                                 ▒▒█
9  COMMIT  24.709s  26ms               ┊                                    ▒█
```

The warehouse needed 42 milliseconds for the `INSERT`, and dbt needed 661 to build it.

**On the command line**, `continuo run attempts` adds the queries up per kind.
`continuo run queries <task-id> <attempt>` lists them one by one, in the order
they were sent. `<attempt>` is the number of the attempt, from 0: attempt 1 on a
page is `0` here. This is the attempt from the example above:

```
$ continuo run queries 7c9e6679-7425-40de-944b-e07fc1f90ae7 0 --human
300 of 312 queries shown: the slowest
  #1  SELECT  sent after 2.1s  took 251ms  14 rows  before the model started
  ...
  #312  CREATE  sent after 26s  took 16s
312 queries: 311 SELECT in 19.6s, 1 CREATE in 16s
```

A line, here and on a page, says:

- the query's place among all queries of the attempt, and its kind
- the table it writes, for a Python node. dbt does not tell the table of a query
- when it was sent: on a page counted from the start of the attempt, as on the time
  axis of its stages, and on the command line from the start of the main container
- how long it took, and its rows when the warehouse tells them
- whether it failed, and on the command line whether it was sent before the model
  started. On a page that is every query left of the dashed line.

Good to know:

- **dbt's own queries are warehouse time too.** dbt asks the warehouse which
  schemas and tables it has before it builds the model. On a page such a query stands
  left of the line `model starts`, and the command line marks it
  `before the model started`. Many of them, or slow ones, mean that dbt's own
  questions cost the time, not your model.
- **A query your model's template sends is the model's.** A template can ask the
  warehouse something, for example with `run_query`, before dbt builds the model.
  The model has started then, so such a query stands right of the line, and has no mark.
- **The list holds at most the 300 slowest queries.** It says so above the first
  query. The numbers per kind count the faster ones too. On a page the time outside the
  listed queries then has a colour of its own and reads `dbt and warehouse`, because
  faster queries can have waited in it.
- **Without the list nobody knows when the queries ran.** That is so when continuo has
  deleted it, or never got it. The page then shows how long the warehouse time was and
  draws no mark for it. **dbt start** and **dbt work** have no holes then and read
  `dbt and warehouse`, because the queries waited somewhere in them.
- **The numbers per kind can be more than the warehouse time.** Two queries that
  run at the same moment count twice in them, and once in the warehouse time.
- **The last queries of a node that was killed or stopped can be missing** from the
  list and from the numbers per kind. The pod sends its numbers to continuo once a
  second. When it is killed at once, for example because it took too much memory,
  the queries after its last message are missing. A query that waited at that last
  message is missing too, but its time up to then is in the warehouse time. Then a page
  shows `dbt and warehouse` outside the listed queries here too. When a node is stopped, the query
  that ran at that moment is in the list, marked `failed`. On a Python node this
  needs runtime 0.23.0 or later: on 0.22.0 that query is missing, and its time
  counts as **runtime work**.
- **continuo never keeps the SQL.** The log of the attempt shows what dbt or your
  script prints of it.
- **continuo keeps the list for 90 days** after the attempt ended. Then it deletes
  the list, and the page and the command say so. The stages, the CPU time, the
  memory and the numbers per kind stay. Your admin can set another number of days:
  the chart value `nodeTelemetry.queryListDays`. The message that brought the list
  to continuo stays in continuo's database for at least 30 days, also when that
  number is lower.

## `no breakdown`

The node's pod tells continuo how the time of the runtime splits up. When nobody
told it, the **runtime start**, the **warehouse time** and the **runtime work**
are one part, called **runtime** and marked `no breakdown` once the attempt has
ended. On the pages that part has the runtime's name, such as
`dbt (no breakdown)`, and a colour of its own. The warehouse then reads
`no breakdown` too, because nobody knows how much of the part was its time.
continuo then knows nothing of the queries. This happens when:

- the node runs with dbt v2, or with a Python runtime older than 0.22.0. These two
  do not tell continuo when their queries start and end
- the numbers did not reach continuo: see
  [what continuo measures in the pod](#what-continuo-measures-in-the-pod)
- an older version of continuo ran the attempt.

`continuo run queries` also says `no breakdown` for an attempt that ended before
its runtime started.

The attempt's log can say more: dbt prints how long it took to build the model.

The CPU time and the memory do not need the queries, so a node on dbt v2 has them
too. When they are missing, they read `not measured`, never 0. This happens when:

- the numbers did not reach continuo
- an older version of continuo ran the attempt
- the pod ran on a machine whose Linux still uses the old version 1 of control
  groups (cgroup v1).

## What continuo measures in the pod

Your node runs in a pod, under a small program of continuo called `mask`, which
keeps secrets out of the log. Beside your node, `mask` starts a second process,
the **telemetry process**. It measures the node and sends the numbers to
continuo's worker, while the node runs and once more when it has ended:

- when the node's code starts, and when the node's runtime ends
- the kind, the time and the rows of each query, and its table when the runtime
  names it, but never the SQL
- the kind of the query that runs now, and when it was sent. On a Python node this
  needs runtime 0.23.0 or later
- the CPU time of the node's container, the memory it uses now and the highest
  memory. The memory is read once a second. So a short peak can be missed, and a
  node that runs for less than a second shows too little memory

The stages of the runtime, the CPU time, the memory and the queries come from
these numbers.

You can notice six things:

- **dbt's log file belongs to continuo.** The telemetry process reads the queries
  of a dbt node from dbt's own log file. So continuo sets where dbt writes it (the
  pod's folder `/continuo/telemetry`), its level (`debug`), its format (JSON) and
  its size: a new file every 10 MiB, with the five files before it kept. These
  settings win over the ones in your image and in `dbt_project.yml`. The folder is
  gone with the pod. What dbt prints, which is the log you read in continuo, keeps
  the level and the format you chose.
- **Some dbt options are refused.** An option in a command wins over these
  settings. So continuo's execution-controller does not start when a command for
  a node in the dbt-commands file names `--log-path`, `--log-level-file`,
  `--log-format-file` or `--log-file-max-bytes`. Its error names the option.
- **The end can take up to 2 seconds longer.** When your node has ended, `mask`
  waits until the worker has the last numbers, but never longer than 2 seconds.
  Usually it takes only milliseconds.
- **The memory and the CPU time include continuo's own processes.** `mask` and the
  telemetry process run in your node's container. So what they use is part of what
  continuo measures, and their memory counts when your cluster limits the memory
  of the container. The table below says how much it is.
- **A dbt node that prints a lot takes a little longer.** dbt writes what it
  prints into its log file too, and writing it as JSON takes more time: about
  0.7 seconds for a node that prints 10 MB. For a node that prints a few lines,
  no added time could be measured.
- **One line in the log** says `the worker did not take the last node telemetry`,
  with the reason, when the last numbers did not reach the worker.

None of this changes what your node does. When the telemetry process fails, or
cannot reach the worker, the node runs on. Its output, its exit code and its
result stay the same, and only the numbers are missing. They are missing too when
the node ends while the worker restarts. A node that runs on after such a restart
tells them again, and its page lists its queries again a few seconds after the
worker is back. In rare cases only the list of its queries is missing. The page and
`continuo run queries` then say so.

This is the most we saw continuo's two processes use in the container of one
node:

| | A node that prints a few lines | A dbt node that prints 10 MB |
|---|---|---|
| Telemetry process: memory | 11 MiB | 18 MiB |
| Telemetry process: CPU time | 50ms | 410ms |
| `mask` and the telemetry process together: memory | 13 MiB | 25 MiB |
| `mask` and the telemetry process together: CPU time | 150ms | 2.300s |

- **Memory:** the two processes run the same program and share its memory. So
  together they take less than the two numbers added up.
- **CPU time:** it depends on the machine. We measured on two machines with 8 CPUs,
  and the faster one needed less than half of these times.
- **Longer nodes:** the numbers come from 236 attempts that ran for 1 to 22 seconds.
  Both processes also work once a second while your node prints nothing. So a node
  that runs for ten minutes takes more of the CPU time: about 1.5 seconds on the
  faster machine, as an estimate.

## `unknown`

A stage is `unknown` when nobody told continuo when it started or when it ended.
It is not zero: the stage took some time, or the attempt never got to it, and
nobody knows which. In a bar, an unknown part is hollow.

It happens in two cases:

- **An older version of continuo dispatched the attempt**, and that version did
  not record these times. The stages before the start of its main container are
  unknown.
- **Nobody saw the main container end.** The pod's machine was lost, the Job
  disappeared, or the pod was gone before the worker saw its end, for example
  because the worker restarted while Kubernetes stopped an attempt that ran past
  its time limit. Every stage after the last moment continuo knows of is unknown.

continuo still knows the whole time, and how long the unknown stages took
together. The list of an attempt's stages shows both. There, the hollow bar of an
unknown stage covers the time in which the stage lies.

The **continuo lease wait** is different. It lies before the first moment
continuo knows of. So when it is unknown, the whole time leaves it out and reads
`+ unknown`.

The same holds for an attempt that ended and of which continuo has no record of
when. Its whole time stops at the last moment continuo knows of, and reads
`+ unknown` too.

The median and the p95 of the whole time, on the page of a node, leave out an
attempt whose whole time reads `+ unknown`. Its other numbers still count in their
medians.

## A task with more than one attempt

When an attempt fails, continuo can try the task again. Each attempt has stages
of its own. The bar of the node adds up all of them, so you see what the failed
attempt cost.

Only the first attempt has a **continuo lease wait**. The task keeps the right to
write its node until its last attempt has ended.

## How exact the times are

- continuo records its own moments in milliseconds.
- The pod tells in milliseconds when the main container started and when the
  runtime ended. continuo measures how wrong the clock of the pod's machine is, and
  corrects these moments.
- **Runtime start**, **warehouse time** and **runtime work** are measured in the
  pod, so a wrong clock does not change them as long as they fit into the attempt.
- When the pod told nothing, continuo uses the start and the end of the container
  that Kubernetes recorded. These are in whole seconds, on the clock of the pod's
  machine. So **Kubernetes start**, **runtime** and **continuo end** can each be
  wrong by about a second, or by more when that clock is wrong.
- A wrong clock never changes the whole time, because continuo records the first
  moment of the attempt and its end itself. What one stage has too much, another
  has too little.
- With two clocks, a moment can seem to lie before the one ahead of it. The stage
  between them then counts as `0ms`, never as less. A moment that seems to lie
  after the end of the attempt counts as that end. While the attempt runs, it
  counts as now.
- An attempt that ended while the worker was offline can mislead. Perhaps nobody
  told continuo that its container started. All the time that followed then
  counts as the last stage continuo knows of, such as **continuo wait**.

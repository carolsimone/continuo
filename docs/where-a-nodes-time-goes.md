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
- [what `no breakdown` means](#no-breakdown)
- [what `unknown` means](#unknown), and when it happens
- [how a retried task looks](#a-task-with-more-than-one-attempt)
- [how exact the times are](#how-exact-the-times-are)

## Where you see it

**The run page.** Open a schedule: the **Run** tab shows its latest run. The
**Past runs** tab has the older ones.

- The top of the page shows the run's **node time**: the time of all its nodes
  added up, and how much of it each system took. Nodes run in parallel, so the
  node time can be longer than the run.
- The list shows one bar per node, split by system. The legend above the list
  names the colours. All bars have the same scale, so the longest bar is the
  node that took longest.
- Click a node to see its attempts. The newest one is open: it lists each stage,
  the pod the attempt ran in and the machine the pod ran on. Click another
  attempt to open it too.

**The node page.** Its **History** tab lists the node's last 50 tasks, with the
same bars. A row opens in the same way. The bars have one scale here too, so
you can compare last night with the nights before.

**The command line.** `continuo run attempts <run-id>` prints the attempts of a
run with their stages. Add a task id to see one task.

An attempt that still runs shows the stage it is in, and its time says
`so far`.

continuo does not mark a node as slower than before. It shows the numbers, and
you judge them.

## The eight stages

The stages are in the order they happen. An attempt is dispatched when continuo
sends it off to run.

| Stage | Whose time | It starts when | It ends when | What makes it long |
|---|---|---|---|---|
| **continuo lease wait** | continuo | the task is ready | its first attempt is dispatched | Another run is writing the same node. Two runs never write one node at the same time. |
| **continuo wait** | continuo | the attempt is dispatched | its Kubernetes Job is created | The most Jobs that may run at once are running, so this one waits for its turn. Or the worker is not connected. |
| **Kubernetes wait** | Kubernetes | the Job is created | Kubernetes has given its pod a machine | No machine has enough free CPU or memory for the pod, or the cluster first has to add a machine. |
| **Kubernetes start** | Kubernetes | the pod has a machine | the pod's main container starts | The machine downloads the node's image, which takes longest the first time. The first steps of the pod, such as copying the node's files into it, count too. |
| **runtime start** | the node's runtime | the main container starts | the node's code starts | dbt reads and compiles a large project, or the Python runtime loads the script. |
| **warehouse time** | the warehouse | a query is sent | its answer is back; all queries are added up | A query reads or writes many rows, or the warehouse is busy. |
| **runtime work** | the node's runtime | the node's code starts | the runtime ends; queries do not count | A Python script computes a lot in the pod. |
| **continuo end** | continuo | the node's runtime ends | continuo has recorded the end of the attempt | The log is large, or the bucket is slow: the worker saves the log before it reports the end. |

The node's runtime is what builds the node: dbt for a dbt node, continuo's
Python runtime for a Python node.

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
| runtime (`no breakdown`) | 42.000s |
| continuo end | 1.300s |
| **whole time** | **48.300s** |

Split by system, continuo took 2.920s, Kubernetes 3.380s and the runtime
42.000s. Most of the time is the node's own work. So the place to look is the
node's code and its queries, not the cluster.

A `0ms` means that the stage took no time that continuo could measure: see
[how exact the times are](#how-exact-the-times-are). A `—` in the column of a
system means that the attempt never got to it.

## `no breakdown`

continuo knows when the main container started and when it ended. It knows no
moment between the two. So the **runtime start**, the **warehouse time** and the
**runtime work** are one part, called **runtime** and marked `no breakdown`. You
see this on every attempt.

The attempt's log can say more: dbt prints how long it took to build the model.

## `unknown`

A stage is `unknown` when nobody told continuo when it started or when it ended.
It is not zero: the stage took some time, or the attempt never got to it, and
nobody knows which. In a bar, an unknown part is hollow.

It happens in two cases:

- **An older version of continuo dispatched the attempt**, and that version did
  not record these times. The stages before the start of its main container are
  unknown.
- **Nobody saw the main container end.** The pod's machine was lost, the Job
  disappeared, Kubernetes deleted the pod because the attempt ran past its time
  limit, or the pod was gone before the worker saw its end. Every stage after the
  last moment continuo knows of is unknown.

continuo still knows the whole time, and how long the unknown stages took
together. The list of an attempt's stages shows both. There, the hollow bar of an
unknown stage covers the time in which the stage lies.

The **continuo lease wait** is different. It lies before the first moment
continuo knows of. So when it is unknown, the whole time leaves it out and reads
`+ unknown`.

## A task with more than one attempt

When an attempt fails, continuo can try the task again. Each attempt has stages
of its own. The bar of the node adds up all of them, so you see what the failed
attempt cost.

Only the first attempt has a **continuo lease wait**. The task keeps the right to
write its node until its last attempt has ended.

## How exact the times are

- continuo records its own moments in milliseconds.
- Kubernetes records the start and the end of a container in whole seconds, on
  the clock of the pod's machine. So **Kubernetes start**, **runtime** and
  **continuo end** can each be wrong by about a second, or by more when that
  clock is wrong. What one of them has too much, another has too little, so the
  whole time stays exact.
- There is one exception. The whole time lasts until continuo recorded the end of
  the attempt or, while the attempt runs, until now. When the machine's clock is
  ahead, the container can seem to start or end after that. The whole time is then
  too long by the difference.
- With two clocks, a moment can seem to lie before the one ahead of it. The stage
  between them then counts as `0ms`, never as less.
- An attempt that ended while the worker was offline can mislead. Perhaps nobody
  told continuo that its container started. All the time that followed then
  counts as the last stage continuo knows of, such as **continuo wait**.

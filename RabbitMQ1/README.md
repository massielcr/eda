# RabbitMQ AMQP 1.0 Examples

This solution demonstrates RabbitMQ messaging patterns with .NET console applications using the `RabbitMQ.AMQP.Client` package and AMQP 1.0.

## Implemented examples

### Hello World

- `HelloWorldPublisher` declares a quorum queue named `hello` and publishes `Hello World!`.
- `HelloWorldConsumer` declares the same queue and consumes messages using a message handler that accepts each delivery.

### Work queues

- `WorkQueuesNewTask` publishes a task message to the quorum queue `task_queue`. An optional command-line argument replaces the default `Hello World!` message.
- `WorkQueuesWorker` consumes from `task_queue` with one initial credit, accepts each delivery after processing, and simulates work with dot-based message delays.

### Publish-subscribe

- `PublishSubscribeEmitLog` declares a fanout exchange named `logs` and publishes log messages.
- `PublishSubscribeReceiveLogs` declares `logs`, creates an exclusive auto-delete queue, binds it to the fanout exchange, and receives broadcast messages.

### Routing

- `RoutingEmitLogDirect` declares a direct exchange named `logs_direct` and publishes using a severity routing key.
- `RoutingReceiveLogsDirect` creates an exclusive queue and binds it to the direct exchange using valid severities passed on the command line.

### Topics

- `TopicsEmitLogTopic` declares a topic exchange named `logs_topic` and publishes a message with a topic routing key.
- `TopicsReceiveLogsTopic` creates an exclusive queue and binds it to `logs_topic` using a topic pattern passed on the command line.

### RPC

- `RPCClient` sends an integer to the `rpc_queue` through a requester and waits for the RPC response.
- `RPCServer` declares and purges `rpc_queue`, exposes a responder handler, and calculates and returns Fibonacci values.

## Project structure

```text
RabbitMQ1/
|-- RabbitMQ1.slnx
|-- README.md
|-- HelloWorldPublisher/
|   |-- HelloWorldPublisher.csproj
|   `-- Program.cs
|-- HelloWorldConsumer/
|   |-- HelloWorldConsumer.csproj
|   `-- Program.cs
|-- WorkQueuesNewTask/
|   |-- WorkQueuesNewTask.csproj
|   `-- Program.cs
|-- WorkQueuesWorker/
|   |-- WorkQueuesWorker.csproj
|   `-- Program.cs
|-- PublishSubscribeEmitLog/
|   |-- PublishSubscribeEmitLog.csproj
|   `-- Program.cs
|-- PublishSubscribeReceiveLogs/
|   |-- PublishSubscribeReceiveLogs.csproj
|   `-- Program.cs
|-- RoutingEmitLogDirect/
|   |-- RoutingEmitLogDirect.csproj
|   `-- Program.cs
|-- RoutingReceiveLogsDirect/
|   |-- RoutingReceiveLogsDirect.csproj
|   `-- Program.cs
|-- TopicsEmitLogTopic/
|   |-- TopicsEmitLogTopic.csproj
|   `-- Program.cs
|-- TopicsReceiveLogsTopic/
|   |-- TopicsReceiveLogsTopic.csproj
|   `-- Program.cs
|-- RPCClient/
|   |-- RPCClient.csproj
|   `-- Program.cs
`-- RPCServer/
	|-- RPCServer.csproj
	`-- Program.cs
```

The solution is organized into these folders:

- **Hello World**: `HelloWorldPublisher`, `HelloWorldConsumer`
- **Work Queues**: `WorkQueuesNewTask`, `WorkQueuesWorker`
- **Publish-Subscribe**: `PublishSubscribeEmitLog`, `PublishSubscribeReceiveLogs`
- **Routing**: `RoutingEmitLogDirect`, `RoutingReceiveLogsDirect`
- **Topics**: `TopicsEmitLogTopic`, `TopicsReceiveLogsTopic`
- **RPC**: `RPCClient`, `RPCServer`

## Technologies and versions

| Technology | Version | Usage |
|---|---:|---|
| .NET | 10.0 (`net10.0`) | Console application target framework |
| C# | SDK default for the .NET 10 project | Source language with implicit usings and nullable reference types enabled |
| RabbitMQ.AMQP.Client | 1.4.1 for the Hello World projects; 1.5.0 for the other projects | AMQP 1.0 environment, connections, publishers, consumers, management, bindings, and RPC |
| AMQP | 1.0 | Messaging protocol used by the client applications |
| RabbitMQ broker | Not pinned in this repository | Hosts queues and exchanges; examples connect to `localhost:5672` |

All projects use `Microsoft.NET.Sdk` and `OutputType=Exe`.

## Prerequisites

- A .NET 10 SDK
- A RabbitMQ broker with AMQP 1.0 support running on `localhost:5672`
- Quorum queue support for the Hello World, work queue, and RPC server examples

## Build

From the repository root:

```powershell
dotnet build .\RabbitMQ1\RabbitMQ1.slnx
```

## Run

Start consumers or servers before their corresponding publishers or clients. For example:

```powershell
dotnet run --project .\RabbitMQ1\HelloWorldConsumer\HelloWorldConsumer.csproj
dotnet run --project .\RabbitMQ1\HelloWorldPublisher\HelloWorldPublisher.csproj
```

Run the other projects in the same way by selecting their project paths and optional routing or topic arguments.

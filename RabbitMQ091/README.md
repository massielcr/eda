# RabbitMQ 0.9.1 Examples

This solution contains .NET console applications demonstrating core RabbitMQ 0.9.1 messaging patterns with the `RabbitMQ.Client` package.

## Implemented examples

### Hello World

- `HelloSend` publishes a `Hello World 0.9.1!` message to the `hello` quorum queue.
- `HelloReceive` declares the same queue and consumes messages with automatic acknowledgements.

### Work queues

- `WorkQueuesNewTask` publishes persistent task messages to the durable `task_queue` quorum queue.
- `WorkQueuesWorker` declares the queue, uses a prefetch count of 1, processes messages, and manually acknowledges them after completing simulated work.

### Publish-subscribe

- `PublishSubscribeEmitLogs` publishes messages to a fanout exchange, broadcasting each message to every bound queue.
- `PublishSubscribeReceiveLogs` creates a temporary queue and binds it to the fanout exchange.

### Routing

- `RoutingEmitLogDirect` publishes a message to a direct exchange using a severity as the routing key.
- `RoutingReceiveLogsDirect` creates a temporary queue and binds it to selected direct-routing severities.

### Topics

- `TopicEmitLogs` publishes messages through a topic exchange using routing keys.
- `TopicReceiveLogs` creates a temporary queue and binds it using a topic pattern supplied by command-line arguments.

### RPC

- `RPCClient` creates a callback queue, publishes a number with a correlation ID and reply queue, and waits for the matching response.
- `RPCServer` consumes RPC requests, calculates Fibonacci values, and publishes responses back to the callback queue while manually acknowledging requests.

### Publisher confirms

- `PublisherConfirms` demonstrates three confirmation strategies: publishing and confirming individual messages, publishing batches, and handling asynchronous acknowledgements and negative acknowledgements with outstanding-confirm tracking.

## Project structure

```text
RabbitMQ091/
|-- RabbitMQ091.slnx
|-- README.md
|-- HelloSend/
|   |-- HelloSend.csproj
|   `-- Send.cs
|-- HelloReceive/
|   |-- HelloReceive.csproj
|   `-- Receive.cs
|-- WorkQueuesNewTask/
|   |-- WorkQueuesNewTask.csproj
|   `-- NewTask.cs
|-- WorkQueuesWorker/
|   |-- WorkQueuesWorker.csproj
|   `-- Worker.cs
|-- PublishSubscribeEmitLogs/
|   |-- PublishSubscribeEmitLogs.csproj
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
|-- TopicEmitLogs/
|   |-- TopicEmitLogs.csproj
|   `-- Program.cs
|-- TopicReceiveLogs/
|   |-- TopicReceiveLogs.csproj
|   `-- Program.cs
|-- RPCClient/
|   |-- RPCClient.csproj
|   |-- RpcClient.cs
|   `-- Program.cs
|-- RPCServer/
|   |-- RPCServer.csproj
|   |-- RpcServer.cs
|   |-- MathHelper.cs
|   `-- Program.cs
`-- PublisherConfirms/
	|-- PublisherConfirms.csproj
	|-- Publisher.cs
	`-- Program.cs
```

The solution is organized into these folders:

- **Hello World**: `HelloReceive`, `HelloSend`
- **Publish-Subscribe**: `PublishSubscribeEmitLogs`, `PublishSubscribeReceiveLogs`
- **PublisherConfirms**: `PublisherConfirms`
- **Routing**: `RoutingEmitLogDirect`, `RoutingReceiveLogsDirect`
- **RPC**: `RPCClient`, `RPCServer`
- **Topics**: `TopicEmitLogs`, `TopicReceiveLogs`
- **Work Queues**: `WorkQueuesNewTask`, `WorkQueuesWorker`

## Technologies and versions

| Technology | Version | Usage |
|---|---:|---|
| .NET | 10.0 (`net10.0`) | Console application target framework |
| C# | SDK default for the .NET 10 project | Source language with implicit usings and nullable reference types enabled |
| RabbitMQ.Client | 7.2.2 | AMQP connections, channels, exchanges, queues, publishing, consumers, acknowledgements, and publisher confirms |
| RabbitMQ broker | Not pinned in this repository | Hosts exchanges and queues; examples connect to `localhost` |

All projects use `Microsoft.NET.Sdk`, `OutputType=Exe`, implicit usings, and nullable reference types.

## Prerequisites

- A .NET 10 SDK
- A RabbitMQ broker running on `localhost`
- RabbitMQ quorum queue support for the Hello World and work queue examples

## Build

From the repository root:

```powershell
dotnet build .\RabbitMQ091\RabbitMQ091.slnx
```

## Run

Start consumers or servers before their corresponding publishers or clients. For example:

```powershell
dotnet run --project .\RabbitMQ091\HelloReceive\HelloReceive.csproj
dotnet run --project .\RabbitMQ091\HelloSend\HelloSend.csproj
```

Publisher-confirm, work queue, publish-subscribe, routing, topic, and RPC projects can be run in the same way by selecting their individual project paths.

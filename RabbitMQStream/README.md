# RabbitMQ Stream Examples

This solution demonstrates RabbitMQ Streams with .NET console applications using the official `RabbitMQ.Stream.Client` package.

## Implemented examples

### Hello World

- `HelloWorldSend` creates a stream named `hello-stream`, produces a message every second, and appends a timestamp to the message body.
- `HelloWorldReceive` creates the same stream and consumes from the first available offset, printing each received message.

### Offset tracking

- `OffsetTrackingSend` creates `stream-offset-tracking-dotnet` and sends 100 messages. The last message has the body `marker`. It waits up to 30 seconds for confirmations from the broker.
- `OffsetTrackingReceive` resumes by querying the stored offset for consumer reference `offset-tracking-tutorial`. It starts from the first offset when no stored offset exists, stores offsets every 10 messages, and stores the marker offset before stopping.

## Project structure

```text
RabbitMQStream/
|-- RabbitMQStream.slnx
|-- README.md
|-- HelloWorldSend/
|   |-- HelloWorldSend.csproj
|   `-- Program.cs
|-- HelloWorldReceive/
|   |-- HelloWorldReceive.csproj
|   `-- Program.cs
|-- OffsetTrackingSend/
|   |-- OffsetTrackingSend.csproj
|   `-- Program.cs
`-- OffsetTrackingReceive/
	|-- OffsetTrackingReceive.csproj
	`-- Program.cs
```

The solution is organized into two folders:

- **Hello World**: `HelloWorldSend` and `HelloWorldReceive`
- **Offset Tracking**: `OffsetTrackingSend` and `OffsetTrackingReceive`

## Technologies and versions

| Technology | Version | Usage |
|---|---:|---|
| .NET | 10.0 (`net10.0`) | Console application target framework |
| C# | SDK default for the .NET 10 project | Source language with implicit usings and nullable reference types enabled |
| RabbitMQ.Stream.Client | 1.13.0 | RabbitMQ Stream connection, stream management, producers, consumers, confirmations, and offset tracking |
| RabbitMQ broker with Streams support | Not pinned in this repository | Hosts the streams used by the examples |

All four projects use `Microsoft.NET.Sdk` and `OutputType=Exe`.

## Prerequisites

- A .NET 10 SDK
- A RabbitMQ broker with the Streams plugin enabled and reachable from the application
- Access through the default `StreamSystemConfig` connection settings, unless the source is updated to provide a custom endpoint or credentials

## Build

From the repository root:

```powershell
dotnet build .\RabbitMQStream\RabbitMQStream.slnx
```

## Run

Start a receiver and a sender as separate console processes.

Hello World:

```powershell
dotnet run --project .\RabbitMQStream\HelloWorldReceive\HelloWorldReceive.csproj
dotnet run --project .\RabbitMQStream\HelloWorldSend\HelloWorldSend.csproj
```

Offset tracking:

```powershell
dotnet run --project .\RabbitMQStream\OffsetTrackingSend\OffsetTrackingSend.csproj
dotnet run --project .\RabbitMQStream\OffsetTrackingReceive\OffsetTrackingReceive.csproj
```

The console applications use `StreamSystem.Create(new StreamSystemConfig())`; they expect a locally accessible RabbitMQ Stream endpoint unless that configuration is changed in the source.

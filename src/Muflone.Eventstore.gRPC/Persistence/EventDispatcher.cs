using EventStore.Client;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Muflone.Messages.Events;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using System.Runtime.CompilerServices;
using System.Text;

namespace Muflone.Eventstore.gRPC.Persistence
{
	public class EventDispatcher : IHostedService
	{
		internal static readonly TimeSpan MinRetryDelay = TimeSpan.FromSeconds(1);
		internal static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

		private readonly IEventBus eventBus;
		private readonly Func<FromAll, CancellationToken, IAsyncEnumerable<StreamMessage>> subscribe;
		private readonly Func<TimeSpan, CancellationToken, Task> delay;
		private readonly IEventStorePositionRepository eventStorePositionRepository;
		private readonly ILogger log;
		private readonly CancellationTokenSource stopping = new();
		private Position lastProcessed;

		public EventDispatcher(ILoggerFactory loggerFactory, EventStoreClient store, IEventBus eventBus, IEventStorePositionRepository eventStorePositionRepository)
			: this(loggerFactory, SubscriptionTo(store ?? throw new ArgumentNullException(nameof(store))), Task.Delay, eventBus, eventStorePositionRepository)
		{
		}

		internal EventDispatcher(ILoggerFactory loggerFactory, Func<FromAll, CancellationToken, IAsyncEnumerable<StreamMessage>> subscribe,
			Func<TimeSpan, CancellationToken, Task> delay, IEventBus eventBus, IEventStorePositionRepository eventStorePositionRepository)
		{
			log = loggerFactory?.CreateLogger(GetType()) ?? throw new ArgumentNullException(nameof(loggerFactory));
			this.subscribe = subscribe;
			this.delay = delay;
			this.eventBus = eventBus ?? throw new ArgumentNullException(nameof(eventBus));
			this.eventStorePositionRepository = eventStorePositionRepository;
		}

		/// <summary>The subscription loop started by StartAsync: it ends only when the dispatcher is stopped or canceled.</summary>
		internal Task Running { get; private set; } = Task.CompletedTask;

		public async Task StartAsync(CancellationToken cancellationToken)
		{
			if (cancellationToken.IsCancellationRequested)
				cancellationToken.ThrowIfCancellationRequested();
			log.LogInformation("EventDispatcher started");

			var position = await eventStorePositionRepository.GetLastPosition();
			lastProcessed = (position != null) ? new Position(position.CommitPosition, position.PreparePosition) : Position.Start;

			//Not awaited or it will never give back control and the app won't start
			Running = SubscribeToAllAsync(CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, stopping.Token).Token);
		}

		public Task StopAsync(CancellationToken cancellationToken)
		{
			if (cancellationToken.IsCancellationRequested)
				return Task.FromCanceled(cancellationToken);

			stopping.Cancel();

			log.LogInformation("EventDispatcher stopped");

			return Task.CompletedTask;
		}

		private static Func<FromAll, CancellationToken, IAsyncEnumerable<StreamMessage>> SubscriptionTo(EventStoreClient store) =>
			(from, cancellationToken) => MessagesOf(store, from, cancellationToken);

		private static async IAsyncEnumerable<StreamMessage> MessagesOf(EventStoreClient store, FromAll from, [EnumeratorCancellation] CancellationToken cancellationToken)
		{
			await using var subscription = store.SubscribeToAll(from, cancellationToken: cancellationToken);
			await foreach (var message in subscription.Messages.WithCancellation(cancellationToken))
				yield return message;
		}

		private async Task SubscribeToAllAsync(CancellationToken cancellationToken)
		{
			var retryDelay = MinRetryDelay;
			while (true)
			{
				try
				{
					// From the last event handled, not from where the process started: after a drop EventStoreDB
					// would otherwise send again all of $all read since startup, only for PublishEvent to discard it.
					await foreach (var message in subscribe(FromAll.After(lastProcessed), cancellationToken))
					{
						retryDelay = MinRetryDelay;
						if (message is StreamMessage.Event(var evnt))
						{
							log.LogDebug($"Received event {evnt.OriginalEventNumber}@{evnt.OriginalStreamId}");
							await PublishEvent(evnt);
						}
					}
					return;
				}
				catch (OperationCanceledException ex)
				{
					log.LogInformation(ex, "Subscription was canceled");
					return;
				}
				catch (ObjectDisposedException ex)
				{
					log.LogInformation(ex, "Subscription was canceled by the user");
					return;
				}
				catch (Exception ex)
				{
					log.LogError(ex, "Subscription was dropped, retrying in {RetryDelay}: {Message}", retryDelay, ex.Message);
				}

				try
				{
					await delay(retryDelay, cancellationToken);
				}
				catch (OperationCanceledException)
				{
					log.LogInformation("Subscription was canceled while waiting to retry");
					return;
				}
				retryDelay = retryDelay * 2 < MaxRetryDelay ? retryDelay * 2 : MaxRetryDelay;
			}
		}

		private async Task PublishEvent(ResolvedEvent resolvedEvent)
		{
			if (!(resolvedEvent.OriginalPosition > lastProcessed))
				return;

			var processedEvent = ProcessRawEvent(resolvedEvent);
			if (processedEvent != null)
			{
				processedEvent.Headers.Set(Constants.CommitPosition, resolvedEvent.OriginalPosition.Value.CommitPosition.ToString());
				processedEvent.Headers.Set(Constants.PreparePosition, resolvedEvent.OriginalPosition.Value.PreparePosition.ToString());
				await eventBus.PublishAsync(processedEvent);
			}

			lastProcessed = resolvedEvent.OriginalPosition.Value;
			await eventStorePositionRepository.Save(new EventStorePosition(lastProcessed.CommitPosition, lastProcessed.PreparePosition));
		}

		private DomainEvent? ProcessRawEvent(ResolvedEvent rawEvent)
		{
			if (rawEvent.OriginalEvent.Metadata.Length > 0 && rawEvent.OriginalEvent.Data.Length > 0)
				return DeserializeEvent(rawEvent.OriginalEvent.Metadata, rawEvent.OriginalEvent.Data);

			return null;
		}

		/// <summary>
		///   Deserializes the event from the raw GetEventStore event to my event.
		///   Took this from a gist that James Nugent posted on the GetEventStore forums.
		/// </summary>
		/// <param name="metadata"></param>
		/// <param name="data"></param>
		/// <returns></returns>
		private DomainEvent? DeserializeEvent(ReadOnlyMemory<byte> metadata, ReadOnlyMemory<byte> data)
		{
			if (JObject.Parse(Encoding.UTF8.GetString(metadata.ToArray())).Property("EventClrTypeName") == null)
				return null;
			var eventClrTypeName = JObject.Parse(Encoding.UTF8.GetString(metadata.ToArray())).Property("EventClrTypeName")!.Value;
			try
			{
				return (DomainEvent?)JsonConvert.DeserializeObject(Encoding.UTF8.GetString(data.ToArray()), Type.GetType((string)eventClrTypeName!)!);
			}
			catch (Exception ex)
			{
				log.LogError(ex.Message);
				return null;
			}
		}
	}
}
using EventStore.Client;
using Microsoft.Extensions.Logging.Abstractions;
using Muflone.Eventstore.gRPC.Persistence;
using Muflone.Messages.Events;
using Muflone.Persistence;
using Xunit;

namespace Muflone.Eventstore.gRPC.Tests;

/// <summary>
/// After a drop the dispatcher subscribes again from the last event it handled, waiting longer and longer
/// between attempts while EventStoreDB stays down, and stops waiting as soon as it is stopped or canceled.
/// </summary>
public class EventDispatcherTests
{
	private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

	[Fact]
	public async Task ADropBeforeTheFirstEvent_SubscribesAgainFromTheStoredPosition()
	{
		var store = new FakeEventStore(Drop(), Drop(), Drop(), End());
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.All(store.SubscribedFrom, from => Assert.Equal(FromAll.After(new Position(100, 100)), from));
		Assert.Equal(4, store.SubscribedFrom.Count);
		Assert.Equal([Seconds(1), Seconds(2), Seconds(4)], store.Waits);
	}

	[Fact]
	public async Task ADropBeforeTheFirstEvent_WithNoStoredPosition_SubscribesAgainFromTheStart()
	{
		var store = new FakeEventStore(Drop(), End());
		var dispatcher = store.Dispatcher(position: null);

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([FromAll.After(Position.Start), FromAll.After(Position.Start)], store.SubscribedFrom);
	}

	[Fact]
	public async Task ADropAfterSomeEvents_SubscribesAgainAfterTheLastOneHandled()
	{
		var store = new FakeEventStore(Drop(At(110), At(120), At(130)), End(At(140)));
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([FromAll.After(new Position(100, 100)), FromAll.After(new Position(130, 130))], store.SubscribedFrom);
		Assert.Equal([110UL, 120UL, 130UL, 140UL], store.Saved);
	}

	[Fact]
	public async Task AnEventAlreadyHandled_IsNotHandledAgainAfterADrop()
	{
		// EventStoreDB may resend the boundary event: it must not move the position nor be published twice.
		var store = new FakeEventStore(Drop(At(110)), End(At(110), At(120)));
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([110UL, 120UL], store.Saved);
	}

	[Fact]
	public async Task AMessage_ResetsTheWaitToTheMinimum()
	{
		var store = new FakeEventStore(Drop(), Drop(), Drop(At(110)), Drop(), End());
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([Seconds(1), Seconds(2), Seconds(1), Seconds(2)], store.Waits);
	}

	[Fact]
	public async Task AMessageThatIsNotAnEvent_ResetsTheWaitToo()
	{
		// The confirmation EventStoreDB sends on connect proves it is back, even with no new event to send.
		var store = new FakeEventStore(Drop(), Drop(), Drop(new StreamMessage.SubscriptionConfirmation("id")), End());
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([Seconds(1), Seconds(2), Seconds(1)], store.Waits);
	}

	[Fact]
	public async Task TheWait_DoublesUpToItsCeiling()
	{
		var store = new FakeEventStore([.. Enumerable.Range(0, 8).Select(_ => Drop()), End()]);
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Equal([1, 2, 4, 8, 16, 30, 30, 30], store.Waits.Select(wait => wait.TotalSeconds));
	}

	[Fact]
	public async Task CancelingDuringTheWait_EndsTheDispatcherWithoutSubscribingAgain()
	{
		var store = new FakeEventStore(Drop(), End()) { WaitForever = true };
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));
		using var cancellation = new CancellationTokenSource();

		await dispatcher.StartAsync(cancellation.Token);
		await store.Waiting.WaitAsync(Timeout);
		cancellation.Cancel();
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Single(store.SubscribedFrom);
	}

	[Fact]
	public async Task StoppingDuringTheWait_EndsTheDispatcherWithoutSubscribingAgain()
	{
		var store = new FakeEventStore(Drop(), End()) { WaitForever = true };
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await store.Waiting.WaitAsync(Timeout);
		await dispatcher.StopAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Single(store.SubscribedFrom);
	}

	[Fact]
	public async Task StoppingWhileSubscribed_EndsTheDispatcherWithoutSubscribingAgain()
	{
		var store = new FakeEventStore(Hang(At(110)), End());
		var dispatcher = store.Dispatcher(new EventStorePosition(100, 100));

		await dispatcher.StartAsync(CancellationToken.None);
		await store.Hanging.WaitAsync(Timeout);
		await dispatcher.StopAsync(CancellationToken.None);
		await dispatcher.Running.WaitAsync(Timeout);

		Assert.Single(store.SubscribedFrom);
		Assert.Empty(store.Waits);
	}

	private static TimeSpan Seconds(int seconds) => TimeSpan.FromSeconds(seconds);

	private static StreamMessage At(ulong position) =>
		new StreamMessage.Event(new ResolvedEvent(
			new EventRecord($"stream-{position}", Uuid.NewUuid(), StreamPosition.Start, new Position(position, position),
				new Dictionary<string, string>
				{
					{ "type", "SomethingHappened" },
					{ "created", DateTime.UtcNow.Ticks.ToString() },
					{ "content-type", "application/json" }
				},
				ReadOnlyMemory<byte>.Empty, ReadOnlyMemory<byte>.Empty),
			null, position));

	private static Subscription Drop(params StreamMessage[] messages) => new(messages, Subscription.Ending.Drop);
	private static Subscription End(params StreamMessage[] messages) => new(messages, Subscription.Ending.End);
	private static Subscription Hang(params StreamMessage[] messages) => new(messages, Subscription.Ending.Hang);

	private sealed record Subscription(StreamMessage[] Messages, Subscription.Ending Then)
	{
		public enum Ending { Drop, End, Hang }
	}

	/// <summary>Plays one scripted subscription per call, in order, and records what the dispatcher asked for.</summary>
	private sealed class FakeEventStore(params Subscription[] subscriptions) : IEventStorePositionRepository, IEventBus
	{
		private int calls;
		private IEventStorePosition? position;
		private readonly TaskCompletionSource waiting = new(TaskCreationOptions.RunContinuationsAsynchronously);
		private readonly TaskCompletionSource hanging = new(TaskCreationOptions.RunContinuationsAsynchronously);

		public List<FromAll> SubscribedFrom { get; } = [];
		public List<TimeSpan> Waits { get; } = [];
		public List<ulong> Saved { get; } = [];
		public bool WaitForever { get; init; }
		public Task Waiting => waiting.Task;
		public Task Hanging => hanging.Task;

		public EventDispatcher Dispatcher(IEventStorePosition? position)
		{
			this.position = position;
			return new EventDispatcher(NullLoggerFactory.Instance, Subscribe, Wait, this, this);
		}

		private async IAsyncEnumerable<StreamMessage> Subscribe(FromAll from,
			[System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
		{
			SubscribedFrom.Add(from);
			var subscription = subscriptions[calls++];
			foreach (var message in subscription.Messages)
			{
				await Task.Yield();
				yield return message;
			}

			switch (subscription.Then)
			{
				case Subscription.Ending.Drop:
					throw new RpcDropped();
				case Subscription.Ending.Hang:
					hanging.TrySetResult();
					await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
					break;
			}
		}

		private async Task Wait(TimeSpan wait, CancellationToken cancellationToken)
		{
			Waits.Add(wait);
			if (!WaitForever)
				return;
			waiting.TrySetResult();
			await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
		}

		public Task<IEventStorePosition> GetLastPosition() => Task.FromResult(position!);

		public Task Save(IEventStorePosition saved)
		{
			Saved.Add(saved.CommitPosition);
			return Task.CompletedTask;
		}

		public Task PublishAsync<T>(T @event, CancellationToken cancellationToken = default) where T : class, IEvent =>
			Task.CompletedTask;
	}

	private sealed class RpcDropped() : Exception("Connection to EventStoreDB was lost");
}

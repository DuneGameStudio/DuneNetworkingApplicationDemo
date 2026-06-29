using System;
using System.Threading.Tasks;
using DuneApplication.Peer;
using DuneApplication.Peer.Interfaces;
using DunePresentation.Packet;
using DunePresentation.Peer.Interfaces;
using Xunit;
using DuneClientClass = DuneClient.DuneClient;

namespace DemoTests
{
    public class ClientTests
    {
        [Fact]
        public void DuneClient_Construction_ThrowsOnNullPacketRegistry()
        {
            Assert.Throws<ArgumentNullException>(() => new DuneClientClass(null!));
        }

        [Fact]
        public void DuneClient_Construction_InitialStateIsDisconnected()
        {
            var client = new DuneClientClass();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Connect_SetsStateToConnecting()
        {
            var client = new DuneClientClass();
            client.Connect("127.0.0.1", 59999);
            Assert.Equal(ConnectionState.Connecting, client.State);
            client.Dispose();
        }

        [Fact]
        public async Task DuneClient_Connect_NonExistentServer_Fails()
        {
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = false
            };
            client.Connect("127.0.0.1", 59999);

            var deadline = TimeSpan.FromSeconds(10);
            var elapsed = TimeSpan.Zero;
            var tick = TimeSpan.FromMilliseconds(50);

            while (elapsed < deadline)
            {
                if (client.State == ConnectionState.FailedMaxRetries)
                {
                    client.Dispose();
                    return;
                }
                await Task.Delay(tick);
                elapsed += tick;
            }

            client.Dispose();
            Assert.Fail("DuneClient did not reach FailedMaxRetries state within 10s; state was " + client.State);
        }

        [Fact]
        public void DuneClient_StateChanged_FiresOnTransition()
        {
            var states = new System.Collections.Generic.List<ConnectionState>();
            var client = new DuneClientClass();
            client.StateChanged += states.Add;

            client.Connect("127.0.0.1", 59999);
            client.Dispose();

            Assert.Contains(ConnectionState.Connecting, states);
        }

        [Fact]
        public void DuneClient_Disconnect_SetsStateToDisconnected()
        {
            var client = new DuneClientClass();
            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Dispose_Idempotent()
        {
            var client = new DuneClientClass();
            client.Dispose();
            client.Dispose();
        }

        [Fact]
        public void DuneClient_Connect_Disconnect_Connect_Cycle()
        {
            var client = new DuneClientClass();
            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = false
            };

            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);

            client.Connect("127.0.0.1", 59999);
            Assert.Equal(ConnectionState.Connecting, client.State);

            client.Disconnect();
            Assert.Equal(ConnectionState.Disconnected, client.State);

            client.Connect("127.0.0.1", 59998);
            Assert.Equal(ConnectionState.Connecting, client.State);

            client.Dispose();
        }

        [Fact]
        public void DuneClient_ReconnectPolicy_AccessibleAndSettable()
        {
            var client = new DuneClientClass();

            var policy = client.ReconnectPolicy;
            Assert.False(policy.Enabled);

            client.ReconnectPolicy = new ReconnectPolicy
            {
                Enabled = true,
                MaxAttempts = 5,
                InitialDelay = TimeSpan.FromSeconds(2),
                MaxDelay = TimeSpan.FromSeconds(30)
            };

            Assert.True(client.ReconnectPolicy.Enabled);
            Assert.Equal(5, client.ReconnectPolicy.MaxAttempts);
            Assert.Equal(TimeSpan.FromSeconds(2), client.ReconnectPolicy.InitialDelay);
            Assert.Equal(TimeSpan.FromSeconds(30), client.ReconnectPolicy.MaxDelay);

            client.Dispose();
        }

        [Fact]
        public void DuneClient_CurrentPeer_IsNullBeforeConnect()
        {
            var client = new DuneClientClass();
            Assert.Null(client.CurrentPeer);
            client.Dispose();
        }

        [Fact]
        public void DuneClient_PeerConnected_Event_Subscribable()
        {
            var client = new DuneClientClass();
            bool fired = false;
            client.PeerConnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }

        [Fact]
        public void DuneClient_PeerDisconnected_Event_Subscribable()
        {
            var client = new DuneClientClass();
            bool fired = false;
            client.PeerDisconnected += _ => fired = true;
            // No exception on subscription
            client.Dispose();
        }
    }
}

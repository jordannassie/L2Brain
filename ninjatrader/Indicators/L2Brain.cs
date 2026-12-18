#region Using declarations
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using NinjaTrader.Cbi;
using NinjaTrader.Data;
using NinjaTrader.NinjaScript;
using NinjaTrader.NinjaScript.Indicators;
#endregion

// L2Brain Level 2 recorder — sends events to local Python service (no ML required).
namespace NinjaTrader.NinjaScript.Indicators
{
	public class L2Brain : Indicator
	{
		private const int ProtocolVersion = 1;
		private const int MaxQueueSize = 50000;
		private const int SendBatchSize = 256;

		private long localSeq;
		private string sessionId = string.Empty;
		private ConcurrentQueue<byte[]> outboundQueue;
		private Thread senderThread;
		private volatile bool senderRunning;
		private TcpClient tcpClient;
		private NetworkStream netStream;
		private readonly object streamLock = new object();
		private DateTime lastConnectAttempt = DateTime.MinValue;
		private bool handshakeComplete;
		private long droppedEvents;
		private double lastBestBid;
		private double lastBestAsk;
		private long lastExchangeTicks;
		private byte[] readBuffer = new byte[8192];
		private readonly List<byte> rxAccumulator = new List<byte>();

		protected override void OnStateChange()
		{
			if (State == State.SetDefaults)
			{
				Description = "L2Brain Level 2 and trade recorder (local TCP to Python).";
				Name = "L2Brain";
				Calculate = Calculate.OnEachTick;
				IsOverlay = true;
				DisplayInDataBox = false;
				DrawOnPricePanel = true;

				BrainHost = "127.0.0.1";
				BrainPort = 7878;
				ReconnectSeconds = 5;
				EnableSender = true;
			}
			else if (State == State.Configure)
			{
				sessionId = string.Format(CultureInfo.InvariantCulture, "nt8-{0:yyyyMMdd-HHmmss}-{1}",
					DateTime.UtcNow, Guid.NewGuid().ToString("N").Substring(0, 8));
				outboundQueue = new ConcurrentQueue<byte[]>();
			}
			else if (State == State.DataLoaded)
			{
				if (EnableSender)
					StartSenderLoop();
			}
			else if (State == State.Terminated)
			{
				StopSenderLoop();
				DisconnectBrain();
			}
		}

		protected override void OnConnectionStatusUpdate(ConnectionStatusEventArgs connectionStatusUpdate)
		{
			EnqueueJson(BuildConnectionEvent(connectionStatusUpdate.Status.ToString()));
			if (connectionStatusUpdate.Status == ConnectionStatus.Disconnected)
			{
				handshakeComplete = false;
				DisconnectBrain();
			}
		}

		protected override void OnMarketDepth(MarketDepthEventArgs marketDepthUpdate)
		{
			UpdateBboFromDepth(marketDepthUpdate);
			long seq = Interlocked.Increment(ref localSeq);
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			long tsExchange = marketDepthUpdate.Time.Ticks > 0
				? ToUnixMs(marketDepthUpdate.Time.ToUniversalTime())
				: tsLocal;

			CheckTimeGap(tsExchange);

			string side = marketDepthUpdate.MarketDataType == MarketDataType.Ask ? "Ask" : "Bid";
			string op = OperationToString(marketDepthUpdate.Operation);
			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"depth_event\",\"local_seq\":{0},\"instrument\":\"{1}\",\"ts_exchange_ms\":{2},\"ts_local_ms\":{3},\"side\":\"{4}\",\"operation\":\"{5}\",\"position\":{6},\"price\":{7},\"volume\":{8},\"market_data_type\":\"{9}\",\"best_bid\":{10},\"best_ask\":{11}}}",
				seq, Escape(Instrument.FullName), tsExchange, tsLocal, side, op,
				marketDepthUpdate.Position, marketDepthUpdate.Price, (long)marketDepthUpdate.Volume,
				marketDepthUpdate.MarketDataType, lastBestBid, lastBestAsk);
			EnqueueJson(json);
		}

		protected override void OnMarketData(MarketDataEventArgs marketDataUpdate)
		{
			if (marketDataUpdate.MarketDataType == MarketDataType.Bid)
				lastBestBid = marketDataUpdate.Price;
			else if (marketDataUpdate.MarketDataType == MarketDataType.Ask)
				lastBestAsk = marketDataUpdate.Price;

			if (marketDataUpdate.MarketDataType != MarketDataType.Last
				&& marketDataUpdate.MarketDataType != MarketDataType.Ask
				&& marketDataUpdate.MarketDataType != MarketDataType.Bid)
				return;

			long seq = Interlocked.Increment(ref localSeq);
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			long tsExchange = marketDataUpdate.Time.Ticks > 0
				? ToUnixMs(marketDataUpdate.Time.ToUniversalTime())
				: tsLocal;

			CheckTimeGap(tsExchange);

			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"market_data\",\"local_seq\":{0},\"instrument\":\"{1}\",\"ts_exchange_ms\":{2},\"ts_local_ms\":{3},\"market_data_type\":\"{4}\",\"price\":{5},\"volume\":{6},\"best_bid\":{7},\"best_ask\":{8}}}",
				seq, Escape(Instrument.FullName), tsExchange, tsLocal,
				marketDataUpdate.MarketDataType, marketDataUpdate.Price, (long)marketDataUpdate.Volume,
				lastBestBid, lastBestAsk);
			EnqueueJson(json);
		}

		private void StartSenderLoop()
		{
			senderRunning = true;
			senderThread = new Thread(SenderWorker) { IsBackground = true, Name = "L2Brain-Sender" };
			senderThread.Start();
		}

		private void StopSenderLoop()
		{
			senderRunning = false;
			if (senderThread != null && senderThread.IsAlive)
				senderThread.Join(2000);
		}

		private void SenderWorker()
		{
			while (senderRunning)
			{
				try
				{
					EnsureConnected();
					if (handshakeComplete)
						FlushOutbound();
					else
						Thread.Sleep(50);
				}
				catch (Exception ex)
				{
					Print("L2Brain sender error: " + ex.Message);
					DisconnectBrain();
					Thread.Sleep(ReconnectSeconds * 1000);
				}
			}
		}

		private void EnsureConnected()
		{
			if (tcpClient != null && tcpClient.Connected && handshakeComplete)
				return;

			if ((DateTime.UtcNow - lastConnectAttempt).TotalSeconds < ReconnectSeconds)
			{
				Thread.Sleep(200);
				return;
			}
			lastConnectAttempt = DateTime.UtcNow;
			DisconnectBrain();

			var client = new TcpClient();
			client.Connect(BrainHost, BrainPort);
			tcpClient = client;
			netStream = client.GetStream();
			handshakeComplete = false;

			string contract = Instrument != null ? Instrument.MasterInstrument.Name : string.Empty;
			string hello = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"hello\",\"protocol_version\":{0},\"client\":\"ninjatrader8\",\"session_id\":\"{1}\",\"instrument\":\"{2}\",\"contract\":\"{3}\"}}",
				ProtocolVersion, Escape(sessionId), Escape(Instrument != null ? Instrument.FullName : ""), Escape(contract));
			WriteFrame(hello);
			DateTime deadline = DateTime.UtcNow.AddSeconds(5);
			while (DateTime.UtcNow < deadline)
			{
				if (TryReadFrame(out string json))
				{
					if (json != null && json.Contains("\"hello_ack\""))
					{
						handshakeComplete = true;
						return;
					}
					if (json != null && json.Contains("\"error\""))
						throw new Exception("L2Brain hello rejected: " + json);
				}
				Thread.Sleep(50);
			}
			throw new Exception("L2Brain hello_ack timeout");
		}

		private bool TryReadFrame(out string json)
		{
			json = null;
			lock (streamLock)
			{
				if (netStream == null || !netStream.DataAvailable)
					return false;
				int n = netStream.Read(readBuffer, 0, readBuffer.Length);
				if (n <= 0)
					return false;
				for (int i = 0; i < n; i++)
					rxAccumulator.Add(readBuffer[i]);
			}
			if (rxAccumulator.Count < 4)
				return false;
			int len = (rxAccumulator[0] << 24) | (rxAccumulator[1] << 16) | (rxAccumulator[2] << 8) | rxAccumulator[3];
			if (len <= 0 || len > 8 * 1024 * 1024)
				throw new Exception("Invalid frame length from brain");
			if (rxAccumulator.Count < 4 + len)
				return false;
			byte[] body = rxAccumulator.GetRange(4, len).ToArray();
			rxAccumulator.RemoveRange(0, 4 + len);
			json = Encoding.UTF8.GetString(body);
			return true;
		}

		private void FlushOutbound()
		{
			int sent = 0;
			while (sent < SendBatchSize && outboundQueue.TryDequeue(out byte[] frame))
			{
				WriteFrameBytes(frame);
				sent++;
			}
			if (sent == 0)
				Thread.Sleep(10);
		}

		private void WriteFrame(string json)
		{
			WriteFrameBytes(EncodeFrame(json));
		}

		private void WriteFrameBytes(byte[] frame)
		{
			lock (streamLock)
			{
				if (netStream == null)
					return;
				netStream.Write(frame, 0, frame.Length);
				netStream.Flush();
			}
		}

		private void DisconnectBrain()
		{
			lock (streamLock)
			{
				try { netStream?.Close(); } catch { }
				try { tcpClient?.Close(); } catch { }
				netStream = null;
				tcpClient = null;
			}
			handshakeComplete = false;
		}

		private void EnqueueJson(string json)
		{
			if (!EnableSender)
				return;
			if (outboundQueue.Count >= MaxQueueSize)
			{
				Interlocked.Increment(ref droppedEvents);
				return;
			}
			outboundQueue.Enqueue(EncodeFrame(json));
		}

		private static byte[] EncodeFrame(string json)
		{
			byte[] body = Encoding.UTF8.GetBytes(json);
			int len = body.Length;
			var frame = new byte[4 + body.Length];
			frame[0] = (byte)((len >> 24) & 0xff);
			frame[1] = (byte)((len >> 16) & 0xff);
			frame[2] = (byte)((len >> 8) & 0xff);
			frame[3] = (byte)(len & 0xff);
			Buffer.BlockCopy(body, 0, frame, 4, body.Length);
			return frame;
		}

		private string BuildConnectionEvent(string status)
		{
			long seq = Interlocked.Increment(ref localSeq);
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			return string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"connection_event\",\"local_seq\":{0},\"state\":\"{1}\",\"ts_local_ms\":{2}}}",
				seq, Escape(status), tsLocal);
		}

		private void CheckTimeGap(long tsExchangeMs)
		{
			if (lastExchangeTicks == 0)
			{
				lastExchangeTicks = tsExchangeMs;
				return;
			}
			if (tsExchangeMs > lastExchangeTicks + 5000)
			{
				long seq = Interlocked.Increment(ref localSeq);
				string json = string.Format(CultureInfo.InvariantCulture,
					"{{\"type\":\"gap_event\",\"local_seq\":{0},\"from_ms\":{1},\"to_ms\":{2}}}",
					seq, lastExchangeTicks, tsExchangeMs);
				EnqueueJson(json);
			}
			lastExchangeTicks = tsExchangeMs;
		}

		private void UpdateBboFromDepth(MarketDepthEventArgs e)
		{
			if (e.Position != 0)
				return;
			if (e.MarketDataType == MarketDataType.Bid && e.Operation != Operation.Remove)
				lastBestBid = e.Price;
			if (e.MarketDataType == MarketDataType.Ask && e.Operation != Operation.Remove)
				lastBestAsk = e.Price;
		}

		private static string OperationToString(Operation op)
		{
			switch (op)
			{
				case Operation.Add: return "Add";
				case Operation.Update: return "Update";
				case Operation.Remove: return "Remove";
				default: return op.ToString();
			}
		}

		private static long ToUnixMs(DateTime utc) =>
			(long)(utc - new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc)).TotalMilliseconds;

		private static string Escape(string s)
		{
			if (string.IsNullOrEmpty(s))
				return string.Empty;
			return s.Replace("\\", "\\\\").Replace("\"", "\\\"");
		}

		#region Properties
		[NinjaScriptProperty]
		[Display(Name = "Brain host", Order = 1, GroupName = "L2Brain")]
		public string BrainHost { get; set; }

		[NinjaScriptProperty]
		[Range(1, 65535)]
		[Display(Name = "Brain port", Order = 2, GroupName = "L2Brain")]
		public int BrainPort { get; set; }

		[NinjaScriptProperty]
		[Range(1, 120)]
		[Display(Name = "Reconnect seconds", Order = 3, GroupName = "L2Brain")]
		public int ReconnectSeconds { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Enable sender", Order = 4, GroupName = "L2Brain")]
		public bool EnableSender { get; set; }
		#endregion
	}
}
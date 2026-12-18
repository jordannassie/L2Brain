#region Using declarations
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using System.Globalization;
using System.Net.Sockets;
using System.IO;
using System.Text;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using NinjaTrader.Cbi;
using NinjaTrader.Data;
using NinjaTrader.Gui.Tools;
using NinjaTrader.NinjaScript;
using NinjaTrader.NinjaScript.DrawingTools;
using NinjaTrader.NinjaScript.Indicators;
#endregion

namespace NinjaTrader.NinjaScript.Indicators
{
	public static class L2BrainRuntime
	{
		public static bool SignalsDisabled;
		public static bool EnableExecution;
		public static string UiState = "DISCONNECTED";
		public static string ActiveOpportunityId = string.Empty;
		public static double PreviewEntry;
		public static double PreviewStop;
		public static double PreviewTarget;
		public static double PreviewPFill;
		public static double PreviewPTarget;
		public static long PreviewExpiresMs;
		public static int PositionTicksPnl;
		public static bool HasOpenPosition;
	}

	public class L2Brain : Indicator
	{
		private const int ProtocolVersion = 1;
		private const int MaxQueueSize = 50000;
		private const int SendBatchSize = 256;

		private long marketSeq;
		private long serverLastAcceptedMarketSeq;
		private long serverLastDurableMarketSeq;
		private bool serverRecorderOnly;
		private readonly object producerSeqLock = new object();
		private string sessionId = string.Empty;
		/// <summary>NT8 producer threads only enqueue here — never block on TCP or unacked list.</summary>
		private ConcurrentQueue<PendingMarketItem> producerMarketQueue;
		private ConcurrentQueue<string> producerControlQueue;
		private int producerBacklog;
		private volatile int forceDisconnect;
		/// <summary>Sender thread only — no lock needed; never touch from OnMarketDepth/OnMarketData.</summary>
		private ConcurrentQueue<byte[]> controlOutbound;
		private readonly List<UnackedMarketFrame> unackedMarket = new List<UnackedMarketFrame>();
		private int unackedSendIndex;
		private long senderLastExchangeTicks;
		private Thread senderThread;
		private volatile bool senderRunning;
		private TcpClient tcpClient;
		private NetworkStream netStream;
		private readonly object streamLock = new object();
		private readonly object statusLock = new object();
		private DateTime lastConnectAttempt = DateTime.MinValue;
		private bool handshakeComplete;
		private long droppedEvents;
		private double lastBestBid;
		private double lastBestAsk;
		private byte[] readBuffer = new byte[8192];
		private readonly List<byte> rxAccumulator = new List<byte>();
		private DateTime lastHeartbeatSentUtc = DateTime.MinValue;
		private DateTime lastServerStatusUtc = DateTime.MinValue;
		private DateTime lastDashRenderUtc = DateTime.MinValue;
		private ServerStatus serverStatus = new ServerStatus();
		private Canvas hudCanvas;
		private bool hudAttached;

		private sealed class UnackedMarketFrame
		{
			public long Seq;
			public byte[] Frame;
		}

		private sealed class PendingMarketItem
		{
			public long Seq;
			public string Json;
		}

		private sealed class ServerStatus
		{
			public bool TcpConnected;
			public long DepthEvents;
			public long TradeEvents;
			public long DepthCommitted;
			public long TradeCommitted;
			public long DepthPending;
			public long TradePending;
			public long DroppedServer;
			public long DroppedClient;
			public string UiState = "DISCONNECTED";
			public string ModelStatus = "no_model";
			public string Integrity = "idle";
			public bool IntegrityOk;
			public string SignalState = "none";
			public string StorageError;
			public string OpportunityId;
			public double Entry;
			public double Stop;
			public double Target;
			public double PFill;
			public double PTarget;
			public long ExpiresMs;
			public long LastAcceptedMarketSeq;
			public long IngestQueueDepth;
		}

		private enum HudVisualState
		{
			Disconnected,
			Error,
			Recording,
			Waiting,
			TradeBuy,
			TradeSell
		}

		protected override void OnStateChange()
		{
			if (State == State.SetDefaults)
			{
				Description = "L2Brain Level 2 recorder and status HUD (local TCP to Python).";
				Name = "L2Brain";
				Calculate = Calculate.OnEachTick;
				IsOverlay = true;
				DisplayInDataBox = false;
				DrawOnPricePanel = true;

				BrainHost = "127.0.0.1";
				BrainPort = 7878;
				ReconnectSeconds = 5;
				EnableSender = true;
				ShowDashboard = true;
				DashboardPosition = TextPosition.TopRight;
				HeartbeatSeconds = 2;
				StatusStaleSeconds = 8;
				EnableExecution = false;
			}
			else if (State == State.Configure)
			{
				sessionId = string.Format(CultureInfo.InvariantCulture, "nt8-{0:yyyyMMdd-HHmmss}-{1}",
					DateTime.UtcNow, Guid.NewGuid().ToString("N").Substring(0, 8));
				producerMarketQueue = new ConcurrentQueue<PendingMarketItem>();
				producerControlQueue = new ConcurrentQueue<string>();
				controlOutbound = new ConcurrentQueue<byte[]>();
			}
			else if (State == State.DataLoaded)
			{
				if (EnableSender)
					StartSenderLoop();
			}
			else if (State == State.Realtime)
			{
				AttachHudButtons();
			}
			else if (State == State.Terminated)
			{
				DetachHudButtons();
				StopSenderLoop();
				DisconnectBrain();
				ClearPreviewLines();
				RemoveDrawObject("L2BrainHud");
			}
		}

		protected override void OnBarUpdate()
		{
			if (!ShowDashboard)
			{
				RemoveDrawObject("L2BrainHud");
				return;
			}
			if ((DateTime.UtcNow - lastDashRenderUtc).TotalMilliseconds < 300)
				return;
			lastDashRenderUtc = DateTime.UtcNow;
			RenderDashboard();
			UpdatePreviewLines();
		}

		protected override void OnConnectionStatusUpdate(ConnectionStatusEventArgs connectionStatusUpdate)
		{
			TryEnqueueProducerControl(BuildConnectionEvent(connectionStatusUpdate.Status.ToString()));
			if (connectionStatusUpdate.Status == ConnectionStatus.Disconnected)
			{
				handshakeComplete = false;
				forceDisconnect = 1;
			}
		}

		protected override void OnMarketDepth(MarketDepthEventArgs marketDepthUpdate)
		{
			UpdateBboFromDepth(marketDepthUpdate);
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			long tsExchange = marketDepthUpdate.Time.Ticks > 0
				? ToUnixMs(marketDepthUpdate.Time.ToUniversalTime())
				: tsLocal;

			lock (producerSeqLock)
			{
				long seq = ++marketSeq;
				string side = marketDepthUpdate.MarketDataType == MarketDataType.Ask ? "Ask" : "Bid";
				string op = OperationToString(marketDepthUpdate.Operation);
				string json = string.Format(CultureInfo.InvariantCulture,
					"{{\"type\":\"depth_event\",\"local_seq\":{0},\"instrument\":\"{1}\",\"ts_exchange_ms\":{2},\"ts_local_ms\":{3},\"side\":\"{4}\",\"operation\":\"{5}\",\"position\":{6},\"price\":{7},\"volume\":{8},\"market_data_type\":\"{9}\",\"best_bid\":{10},\"best_ask\":{11}}}",
					seq, Escape(Instrument.FullName), tsExchange, tsLocal, side, op,
					marketDepthUpdate.Position, marketDepthUpdate.Price, (long)marketDepthUpdate.Volume,
					marketDepthUpdate.MarketDataType, lastBestBid, lastBestAsk);
				TryEnqueueProducerMarketCore(json, seq);
			}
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

			long tsLocal = ToUnixMs(DateTime.UtcNow);
			long tsExchange = marketDataUpdate.Time.Ticks > 0
				? ToUnixMs(marketDataUpdate.Time.ToUniversalTime())
				: tsLocal;

			lock (producerSeqLock)
			{
				long seq = ++marketSeq;
				string json = string.Format(CultureInfo.InvariantCulture,
					"{{\"type\":\"market_data\",\"local_seq\":{0},\"instrument\":\"{1}\",\"ts_exchange_ms\":{2},\"ts_local_ms\":{3},\"market_data_type\":\"{4}\",\"price\":{5},\"volume\":{6},\"best_bid\":{7},\"best_ask\":{8}}}",
					seq, Escape(Instrument.FullName), tsExchange, tsLocal,
					marketDataUpdate.MarketDataType, marketDataUpdate.Price, (long)marketDataUpdate.Volume,
					lastBestBid, lastBestAsk);
				TryEnqueueProducerMarketCore(json, seq);
			}
		}

		private void RenderDashboard()
		{
			ServerStatus snap = GetStatusSnapshot();
			HudVisualState visual = ResolveHudState(snap);
			string text = BuildMergedDashboardText(snap, visual);
			Brush bg = BackgroundForState(visual);
			var font = new SimpleFont("Consolas", 9);
			Draw.TextFixed(this, "L2BrainHud", text, DashboardPosition, Brushes.White, font, bg, bg, 96);
		}

		private static string BuildMergedDashboardText(ServerStatus snap, HudVisualState visual)
		{
			string label = visual == HudVisualState.TradeBuy ? "TRADE BUY"
				: visual == HudVisualState.TradeSell ? "TRADE SELL"
				: string.IsNullOrEmpty(snap.UiState) ? "DISCONNECTED" : snap.UiState;

			bool live = snap.TcpConnected;
			string l2 = live
				? string.Format(CultureInfo.InvariantCulture, "L2   {0,8:N0} {1,8:N0} {2,6:N0}",
					snap.DepthEvents, snap.DepthCommitted, snap.DepthPending)
				: "L2      —      —      —";
			string trd = live
				? string.Format(CultureInfo.InvariantCulture, "Trd  {0,8:N0} {1,8:N0} {2,6:N0}",
					snap.TradeEvents, snap.TradeCommitted, snap.TradePending)
				: "Trd     —      —      —";

			string integrity = string.IsNullOrEmpty(snap.Integrity) ? "idle" : snap.Integrity;
			long seqShown = live ? snap.LastAcceptedMarketSeq : 0;
			string meta1 = live
				? string.Format(CultureInfo.InvariantCulture, "int  {0,-10} seq  {1,8:N0}", integrity, seqShown)
				: "int  disconnected";
			string mode = serverRecorderOnly ? "recorder" : (string.IsNullOrEmpty(snap.ModelStatus) ? "no_model" : snap.ModelStatus);
			string meta2 = live
				? string.Format(CultureInfo.InvariantCulture, "mdl  {0,-10} que  {1,8:N0}", mode, snap.IngestQueueDepth)
				: string.Format(CultureInfo.InvariantCulture, "mdl  {0}", mode);

			var lines = new List<string>
			{
				string.Format(CultureInfo.InvariantCulture, "L2Brain · {0}", label),
				"        rcv      cmt    pnd",
				l2,
				trd,
				meta1,
				meta2,
			};

			if (live && (snap.DroppedServer > 0 || snap.DroppedClient > 0))
			{
				lines.Add(string.Format(CultureInfo.InvariantCulture, "drop srv{0} cli{1}",
					snap.DroppedServer, snap.DroppedClient));
			}
			if (!string.IsNullOrEmpty(snap.StorageError))
				lines.Add("stor " + snap.StorageError);

			if (!serverRecorderOnly)
			{
				if (visual == HudVisualState.TradeBuy || visual == HudVisualState.TradeSell)
				{
					lines.Add(string.Format(CultureInfo.InvariantCulture, "P(fill) {0:P0}  P(TP) {1:P0}",
						snap.PFill, snap.PTarget));
				}
				if (L2BrainRuntime.HasOpenPosition)
				{
					lines.Add(string.Format(CultureInfo.InvariantCulture, "Pos: {0}t  [Exit]",
						L2BrainRuntime.PositionTicksPnl));
				}
			}

			lines.Add("F8 Accept · F9 Skip · F10 Off · F11 Exit");
			return string.Join("\n", lines);
		}

		private static Brush BackgroundForState(HudVisualState state)
		{
			switch (state)
			{
				case HudVisualState.TradeBuy:
					return new SolidColorBrush(Color.FromRgb(22, 120, 52));
				case HudVisualState.TradeSell:
					return new SolidColorBrush(Color.FromRgb(160, 40, 40));
				case HudVisualState.Waiting:
					return new SolidColorBrush(Color.FromRgb(90, 90, 96));
				case HudVisualState.Recording:
					return new SolidColorBrush(Color.FromRgb(90, 90, 96));
				case HudVisualState.Error:
				case HudVisualState.Disconnected:
				default:
					return new SolidColorBrush(Color.FromRgb(180, 95, 30));
			}
		}

		private HudVisualState ResolveHudState(ServerStatus snap)
		{
			if (!snap.TcpConnected || IsStatusStale())
				return HudVisualState.Disconnected;
			if (!string.IsNullOrEmpty(snap.StorageError) || !snap.IntegrityOk)
				return HudVisualState.Error;
			if (string.Equals(snap.UiState, "TRADE_BUY", StringComparison.OrdinalIgnoreCase)
				|| string.Equals(snap.SignalState, "buy", StringComparison.OrdinalIgnoreCase))
				return HudVisualState.TradeBuy;
			if (string.Equals(snap.UiState, "TRADE_SELL", StringComparison.OrdinalIgnoreCase)
				|| string.Equals(snap.SignalState, "sell", StringComparison.OrdinalIgnoreCase))
				return HudVisualState.TradeSell;
			if (string.Equals(snap.UiState, "WAITING", StringComparison.OrdinalIgnoreCase))
				return HudVisualState.Waiting;
			if (serverRecorderOnly || string.Equals(snap.ModelStatus, "recorder", StringComparison.OrdinalIgnoreCase))
				return HudVisualState.Waiting;
			return HudVisualState.Recording;
		}

		private bool IsStatusStale()
		{
			if (lastServerStatusUtc == DateTime.MinValue)
				return handshakeComplete;
			return (DateTime.UtcNow - lastServerStatusUtc).TotalSeconds > StatusStaleSeconds;
		}

		private ServerStatus GetStatusSnapshot()
		{
			lock (statusLock)
			{
				return new ServerStatus
				{
					TcpConnected = serverStatus.TcpConnected,
					DepthEvents = serverStatus.DepthEvents,
					TradeEvents = serverStatus.TradeEvents,
					DepthCommitted = serverStatus.DepthCommitted,
					TradeCommitted = serverStatus.TradeCommitted,
					DepthPending = serverStatus.DepthPending,
					TradePending = serverStatus.TradePending,
					DroppedServer = serverStatus.DroppedServer,
					DroppedClient = serverStatus.DroppedClient,
					UiState = serverStatus.UiState,
					ModelStatus = serverStatus.ModelStatus,
					Integrity = serverStatus.Integrity,
					IntegrityOk = serverStatus.IntegrityOk,
					SignalState = serverStatus.SignalState,
					StorageError = serverStatus.StorageError,
					OpportunityId = serverStatus.OpportunityId,
					Entry = serverStatus.Entry,
					Stop = serverStatus.Stop,
					Target = serverStatus.Target,
					PFill = serverStatus.PFill,
					PTarget = serverStatus.PTarget,
					ExpiresMs = serverStatus.ExpiresMs,
					LastAcceptedMarketSeq = serverStatus.LastAcceptedMarketSeq,
					IngestQueueDepth = serverStatus.IngestQueueDepth,
				};
			}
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
					if (forceDisconnect != 0)
					{
						forceDisconnect = 0;
						DisconnectBrain(gracefulFlush: true);
						Thread.Sleep(ReconnectSeconds * 1000);
						continue;
					}
					DrainProducerQueue();
					EnsureConnected();
					PumpInbound();
					if (handshakeComplete)
					{
						MaybeSendHeartbeat();
						FlushOutbound();
					}
					else
						Thread.Sleep(50);
				}
				catch (SocketException ex)
				{
					Print("L2Brain socket: " + ex.Message);
					DisconnectBrain(gracefulFlush: true);
					Thread.Sleep(ReconnectSeconds * 1000);
				}
				catch (IOException ex)
				{
					Print("L2Brain IO: " + ex.Message);
					DisconnectBrain(gracefulFlush: true);
					Thread.Sleep(ReconnectSeconds * 1000);
				}
				catch (Exception ex)
				{
					Print("L2Brain sender error: " + ex.Message);
					DisconnectBrain(gracefulFlush: true);
					Thread.Sleep(ReconnectSeconds * 1000);
				}
			}
			FlushOutboundDrain();
		}

		private void MaybeSendHeartbeat()
		{
			if ((DateTime.UtcNow - lastHeartbeatSentUtc).TotalSeconds < HeartbeatSeconds)
				return;
			lastHeartbeatSentUtc = DateTime.UtcNow;
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			long cliDrop = Interlocked.Read(ref droppedEvents);
			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"heartbeat\",\"ts_local_ms\":{0},\"client_dropped_events\":{1}}}", tsLocal, cliDrop);
			TryEnqueueProducerControl(json);
		}

		private void PumpInbound()
		{
			for (int i = 0; i < 32; i++)
			{
				if (!TryReadFrame(out string json))
					break;
				if (!string.IsNullOrEmpty(json))
					ApplyServerJson(json);
			}
		}

		private void ApplyServerJson(string json)
		{
			if (json.IndexOf("\"error\"", StringComparison.Ordinal) >= 0)
				return;

			bool statusMsg = json.IndexOf("\"heartbeat_ack\"", StringComparison.Ordinal) >= 0
				|| json.IndexOf("\"status_push\"", StringComparison.Ordinal) >= 0
				|| json.IndexOf("\"hello_ack\"", StringComparison.Ordinal) >= 0
				|| json.IndexOf("\"stats\"", StringComparison.Ordinal) >= 0;

			if (json.IndexOf("\"session_end\"", StringComparison.Ordinal) >= 0)
			{
				lock (statusLock)
					serverStatus.TcpConnected = false;
				return;
			}

			if (!statusMsg)
				return;

			lock (statusLock)
			{
				serverStatus.TcpConnected = true;
				if (JsonTryULong(json, "depth_events", out ulong d))
					serverStatus.DepthEvents = (long)d;
				if (JsonTryULong(json, "trade_events", out ulong t))
					serverStatus.TradeEvents = (long)t;
				if (JsonTryULong(json, "depth_events_committed", out ulong depthCommitted))
					serverStatus.DepthCommitted = (long)depthCommitted;
				if (JsonTryULong(json, "trade_events_committed", out ulong tc))
					serverStatus.TradeCommitted = (long)tc;
				if (JsonTryULong(json, "depth_events_pending", out ulong dp))
					serverStatus.DepthPending = (long)dp;
				if (JsonTryULong(json, "trade_events_pending", out ulong tp))
					serverStatus.TradePending = (long)tp;
				if (JsonTryULong(json, "dropped_events", out ulong ds))
					serverStatus.DroppedServer = (long)ds;
				if (JsonTryULong(json, "client_dropped_events", out ulong clientDropped))
					serverStatus.DroppedClient = (long)clientDropped;
				string ui = JsonString(json, "ui_state");
				if (!string.IsNullOrEmpty(ui))
					serverStatus.UiState = ui;
				string model = JsonString(json, "model_status");
				if (!string.IsNullOrEmpty(model))
					serverStatus.ModelStatus = model;
				string integrity = JsonString(json, "integrity");
				if (!string.IsNullOrEmpty(integrity))
					serverStatus.Integrity = integrity;
				bool integrityDefault = serverStatus.Integrity == "ok" || serverStatus.Integrity == "idle";
				serverStatus.IntegrityOk = JsonBool(json, "integrity_ok", integrityDefault);
				string signal = JsonString(json, "signal_state");
				if (!string.IsNullOrEmpty(signal))
					serverStatus.SignalState = signal;
				string storageErr = JsonString(json, "storage_error");
				serverStatus.StorageError = storageErr;
				ParseOpportunity(json);
				if (JsonTryULong(json, "last_accepted_market_seq", out ulong las))
				{
					serverStatus.LastAcceptedMarketSeq = (long)las;
					if (las > 0)
						serverLastAcceptedMarketSeq = (long)las;
				}
				if (JsonTryBool(json, "recorder_only", false))
					serverRecorderOnly = true;
				else if (json.IndexOf("\"recorder_only\":false", StringComparison.Ordinal) >= 0)
					serverRecorderOnly = false;
				if (JsonTryULong(json, "last_durable_market_seq", out ulong lds))
				{
					if (lds > (ulong)serverLastDurableMarketSeq)
					{
						serverLastDurableMarketSeq = (long)lds;
						PruneUnackedContiguous(serverLastDurableMarketSeq);
					}
				}
				if (JsonTryULong(json, "ingest_queue_depth", out ulong iq))
					serverStatus.IngestQueueDepth = (long)iq;
			}
			SyncRuntimeFromStatus();
			lastServerStatusUtc = DateTime.UtcNow;
		}

		private void ParseOpportunity(string json)
		{
			int idx = json.IndexOf("\"opportunity\"", StringComparison.Ordinal);
			if (idx < 0)
			{
				serverStatus.OpportunityId = string.Empty;
				return;
			}
			string sub = json.Substring(idx);
			serverStatus.OpportunityId = JsonString(sub, "opportunity_id") ?? string.Empty;
			if (JsonTryDouble(sub, "entry", out double en))
				serverStatus.Entry = en;
			if (JsonTryDouble(sub, "stop", out double sl))
				serverStatus.Stop = sl;
			if (JsonTryDouble(sub, "target", out double tp))
				serverStatus.Target = tp;
			if (JsonTryDouble(sub, "p_fill", out double pf))
				serverStatus.PFill = pf;
			if (JsonTryDouble(sub, "p_target_before_stop", out double pt))
				serverStatus.PTarget = pt;
			if (JsonTryULong(sub, "expires_ts_ms", out ulong ex))
				serverStatus.ExpiresMs = (long)ex;
		}

		private void SyncRuntimeFromStatus()
		{
			lock (statusLock)
			{
				L2BrainRuntime.UiState = serverStatus.UiState;
				L2BrainRuntime.ActiveOpportunityId = serverStatus.OpportunityId ?? string.Empty;
				L2BrainRuntime.PreviewEntry = serverStatus.Entry;
				L2BrainRuntime.PreviewStop = serverStatus.Stop;
				L2BrainRuntime.PreviewTarget = serverStatus.Target;
				L2BrainRuntime.PreviewPFill = serverStatus.PFill;
				L2BrainRuntime.PreviewPTarget = serverStatus.PTarget;
				L2BrainRuntime.PreviewExpiresMs = serverStatus.ExpiresMs;
				L2BrainRuntime.EnableExecution = EnableExecution;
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

			var client = new TcpClient { NoDelay = true };
			client.Connect(BrainHost, BrainPort);
			tcpClient = client;
			netStream = client.GetStream();
			handshakeComplete = false;
			rxAccumulator.Clear();

			string contract = Instrument != null ? Instrument.MasterInstrument.Name : string.Empty;
			long resumeSeq;
			lock (statusLock)
				resumeSeq = serverLastDurableMarketSeq > 0
					? serverLastDurableMarketSeq
					: serverLastAcceptedMarketSeq;
			string hello;
			if (resumeSeq > 0)
			{
				hello = string.Format(CultureInfo.InvariantCulture,
					"{{\"type\":\"hello\",\"protocol_version\":{0},\"client\":\"ninjatrader8\",\"session_id\":\"{1}\",\"instrument\":\"{2}\",\"contract\":\"{3}\",\"last_market_seq\":{4}}}",
					ProtocolVersion, Escape(sessionId), Escape(Instrument != null ? Instrument.FullName : ""), Escape(contract), resumeSeq);
			}
			else
			{
				hello = string.Format(CultureInfo.InvariantCulture,
					"{{\"type\":\"hello\",\"protocol_version\":{0},\"client\":\"ninjatrader8\",\"session_id\":\"{1}\",\"instrument\":\"{2}\",\"contract\":\"{3}\"}}",
					ProtocolVersion, Escape(sessionId), Escape(Instrument != null ? Instrument.FullName : ""), Escape(contract));
			}
			WriteFrameSafe(hello);
			DateTime deadline = DateTime.UtcNow.AddSeconds(5);
			while (DateTime.UtcNow < deadline)
			{
				if (TryReadFrame(out string json))
				{
					if (json != null && json.Contains("\"hello_ack\""))
					{
						handshakeComplete = true;
						ApplyServerJson(json);
						lastServerStatusUtc = DateTime.UtcNow;
						lock (statusLock)
							serverStatus.TcpConnected = true;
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
				if (netStream == null)
					return false;
				if (!netStream.DataAvailable)
					return false;
				try
				{
					int n = netStream.Read(readBuffer, 0, readBuffer.Length);
					if (n <= 0)
						return false;
					for (int i = 0; i < n; i++)
						rxAccumulator.Add(readBuffer[i]);
				}
				catch (SocketException)
				{
					return false;
				}
				catch (IOException)
				{
					return false;
				}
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
			while (sent < SendBatchSize && controlOutbound.TryDequeue(out byte[] frame))
			{
				WriteFrameBytes(frame);
				sent++;
			}
			if (sent < SendBatchSize)
				sent += FlushUnackedMarket(SendBatchSize - sent);
			if (sent == 0)
				Thread.Sleep(10);
		}

		private int FlushUnackedMarket(int budget)
		{
			if (budget <= 0)
				return 0;
			int n = 0;
			while (unackedSendIndex < unackedMarket.Count && n < budget)
			{
				byte[] frame = unackedMarket[unackedSendIndex].Frame;
				WriteFrameBytes(frame);
				unackedSendIndex++;
				n++;
			}
			return n;
		}

		private void PruneUnackedContiguous(long durableSeq)
		{
			if (unackedMarket.Count == 0)
				return;
			long nextAck = unackedMarket[0].Seq;
			int removed = 0;
			while (unackedMarket.Count > 0
				&& unackedMarket[0].Seq == nextAck
				&& nextAck <= durableSeq)
			{
				unackedMarket.RemoveAt(0);
				nextAck++;
				removed++;
			}
			if (removed > 0)
				unackedSendIndex = Math.Max(0, unackedSendIndex - removed);
		}

		private void ResetUnackedSendCursor()
		{
			unackedSendIndex = 0;
		}

		private long senderLastEnqueuedSeq;

		private void DrainProducerQueue()
		{
			while (producerMarketQueue.TryDequeue(out PendingMarketItem item))
			{
				Interlocked.Decrement(ref producerBacklog);
				if (senderLastEnqueuedSeq != 0 && item.Seq != senderLastEnqueuedSeq + 1)
					Print(string.Format(CultureInfo.InvariantCulture,
						"L2Brain seq order warning: expected {0}, got {1}",
						senderLastEnqueuedSeq + 1, item.Seq));
				senderLastEnqueuedSeq = item.Seq;
				TrackExchangeTsOnSender(item.Json);
				unackedMarket.Add(new UnackedMarketFrame
				{
					Seq = item.Seq,
					Frame = EncodeFrame(item.Json),
				});
			}
			while (producerControlQueue.TryDequeue(out string json))
			{
				Interlocked.Decrement(ref producerBacklog);
				controlOutbound.Enqueue(EncodeFrame(json));
			}
		}

		private void TrackExchangeTsOnSender(string json)
		{
			long tsExchange = 0;
			string needle = "\"ts_exchange_ms\":";
			int i = json.IndexOf(needle, StringComparison.Ordinal);
			if (i >= 0)
			{
				i += needle.Length;
				int j = i;
				while (j < json.Length && char.IsDigit(json[j]))
					j++;
				long.TryParse(json.Substring(i, j - i), NumberStyles.Integer, CultureInfo.InvariantCulture, out tsExchange);
			}
			if (tsExchange > senderLastExchangeTicks)
				senderLastExchangeTicks = tsExchange;
		}

		private bool TryEnqueueProducerMarketCore(string json, long seq)
		{
			if (!EnableSender)
				return false;
			int n = Interlocked.Increment(ref producerBacklog);
			if (n > MaxQueueSize)
			{
				Interlocked.Decrement(ref producerBacklog);
				Interlocked.Increment(ref droppedEvents);
				return false;
			}
			producerMarketQueue.Enqueue(new PendingMarketItem { Seq = seq, Json = json });
			return true;
		}

		private bool TryEnqueueProducerControl(string json)
		{
			if (!EnableSender)
				return false;
			int n = Interlocked.Increment(ref producerBacklog);
			if (n > MaxQueueSize)
			{
				Interlocked.Decrement(ref producerBacklog);
				Interlocked.Increment(ref droppedEvents);
				return false;
			}
			producerControlQueue.Enqueue(json);
			return true;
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

		private void WriteFrameSafe(string json)
		{
			try
			{
				WriteFrame(json);
			}
			catch (SocketException)
			{
				DisconnectBrain(gracefulFlush: false);
			}
			catch (IOException)
			{
				DisconnectBrain(gracefulFlush: false);
			}
		}

		private void FlushOutboundDrain()
		{
			if (!handshakeComplete)
				return;
			while (controlOutbound.TryDequeue(out byte[] frame))
			{
				try { WriteFrameBytes(frame); }
				catch (SocketException) { break; }
				catch (IOException) { break; }
			}
			try
			{
				FlushUnackedMarket(int.MaxValue);
			}
			catch (SocketException) { }
			catch (IOException) { }
		}

		private void DisconnectBrain(bool gracefulFlush = false)
		{
			if (gracefulFlush)
				FlushOutboundDrain();
			lock (streamLock)
			{
				try
				{
					if (tcpClient != null && tcpClient.Client != null && tcpClient.Connected)
						tcpClient.Client.Shutdown(SocketShutdown.Send);
				}
				catch { }
				try { netStream?.Close(); } catch { }
				try { tcpClient?.Close(); } catch { }
				netStream = null;
				tcpClient = null;
			}
			handshakeComplete = false;
			ResetUnackedSendCursor();
			lock (statusLock)
				serverStatus.TcpConnected = false;
		}

		private void AttachHudButtons()
		{
			if (hudAttached || ChartControl == null)
				return;
			hudAttached = true;
			ChartControl.Dispatcher.InvokeAsync(() =>
			{
				var greyBtn = new SolidColorBrush(Color.FromRgb(72, 72, 78));
				hudCanvas = new Canvas
				{
					Width = 130,
					Height = 72,
					HorizontalAlignment = HorizontalAlignment.Right,
					VerticalAlignment = VerticalAlignment.Top,
					Margin = new Thickness(0, 138, 8, 0),
					Background = greyBtn,
				};
				var accept = MakeHudButton("ACCEPT", 0, () => SendUserAction("accept"));
				var skip = MakeHudButton("SKIP", 24, () => SendUserAction("skip"));
				var exitBtn = MakeHudButton("EXIT", 48, () => SendUserAction("exit"));
				hudCanvas.Children.Add(accept);
				hudCanvas.Children.Add(skip);
				hudCanvas.Children.Add(exitBtn);
				if (ChartControl.Parent is System.Windows.Controls.Panel chartPanel)
				{
					chartPanel.Children.Add(hudCanvas);
					System.Windows.Controls.Panel.SetZIndex(hudCanvas, 1000);
				}
				ChartControl.PreviewKeyDown += OnChartKeyDown;
			});
		}

		private void DetachHudButtons()
		{
			if (!hudAttached || ChartControl == null)
				return;
			ChartControl.Dispatcher.InvokeAsync(() =>
			{
				ChartControl.PreviewKeyDown -= OnChartKeyDown;
				if (hudCanvas != null && ChartControl.Parent is System.Windows.Controls.Panel chartPanel)
					chartPanel.Children.Remove(hudCanvas);
				hudCanvas = null;
			});
			hudAttached = false;
		}

		private static Button MakeHudButton(string text, double top, Action onClick)
		{
			var btn = new Button
			{
				Content = text,
				Width = 120,
				Height = 20,
				FontSize = 10,
				Margin = new Thickness(0, top, 0, 0),
			};
			btn.Click += (s, e) => onClick();
			return btn;
		}

		private void OnChartKeyDown(object sender, KeyEventArgs e)
		{
			if (e.Key == Key.F8)
				SendUserAction("accept");
			else if (e.Key == Key.F9)
				SendUserAction("skip");
			else if (e.Key == Key.F10)
			{
				L2BrainRuntime.SignalsDisabled = !L2BrainRuntime.SignalsDisabled;
				SendUserAction(L2BrainRuntime.SignalsDisabled ? "disable" : "enable");
			}
			else if (e.Key == Key.F11)
				SendUserAction("exit");
		}

		private void SendUserAction(string action)
		{
			string opp = L2BrainRuntime.ActiveOpportunityId ?? string.Empty;
			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"user_action\",\"action\":\"{0}\",\"opportunity_id\":\"{1}\",\"instrument\":\"{2}\"}}",
				Escape(action), Escape(opp), Escape(Instrument != null ? Instrument.FullName : ""));
			TryEnqueueProducerControl(json);
		}

		private void UpdatePreviewLines()
		{
			if (L2BrainRuntime.SignalsDisabled || string.IsNullOrEmpty(L2BrainRuntime.ActiveOpportunityId))
			{
				ClearPreviewLines();
				return;
			}
			if (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() >= L2BrainRuntime.PreviewExpiresMs)
			{
				ClearPreviewLines();
				return;
			}
			if (L2BrainRuntime.PreviewEntry > 0)
				Draw.HorizontalLine(this, "L2BrainEN", L2BrainRuntime.PreviewEntry, Brushes.White);
			if (L2BrainRuntime.PreviewTarget > 0)
				Draw.HorizontalLine(this, "L2BrainTP", L2BrainRuntime.PreviewTarget, Brushes.LimeGreen);
			if (L2BrainRuntime.PreviewStop > 0)
				Draw.HorizontalLine(this, "L2BrainSL", L2BrainRuntime.PreviewStop, Brushes.Red);
		}

		private void ClearPreviewLines()
		{
			RemoveDrawObject("L2BrainEN");
			RemoveDrawObject("L2BrainTP");
			RemoveDrawObject("L2BrainSL");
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
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			return string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"connection_event\",\"state\":\"{0}\",\"ts_local_ms\":{1}}}",
				Escape(status), tsLocal);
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

		private static string JsonString(string json, string key)
		{
			string q = "\"" + key + "\":\"";
			int start = json.IndexOf(q, StringComparison.Ordinal);
			if (start < 0)
				return null;
			start += q.Length;
			int end = json.IndexOf('"', start);
			if (end < 0)
				return null;
			return json.Substring(start, end - start);
		}

		private static bool JsonBool(string json, string key, bool fallback)
		{
			string t = "\"" + key + "\":true";
			if (json.IndexOf(t, StringComparison.Ordinal) >= 0)
				return true;
			string f = "\"" + key + "\":false";
			if (json.IndexOf(f, StringComparison.Ordinal) >= 0)
				return false;
			return fallback;
		}

		private static bool JsonTryULong(string json, string key, out ulong value)
		{
			value = 0;
			string needle = "\"" + key + "\":";
			int start = json.IndexOf(needle, StringComparison.Ordinal);
			if (start < 0)
				return false;
			start += needle.Length;
			int end = start;
			while (end < json.Length && (char.IsDigit(json[end]) || json[end] == '.'))
				end++;
			return ulong.TryParse(json.Substring(start, end - start), NumberStyles.Integer, CultureInfo.InvariantCulture, out value);
		}

		private static bool JsonTryDouble(string json, string key, out double value)
		{
			value = 0;
			string needle = "\"" + key + "\":";
			int start = json.IndexOf(needle, StringComparison.Ordinal);
			if (start < 0)
				return false;
			start += needle.Length;
			int end = start;
			while (end < json.Length && "0123456789.-eE+".IndexOf(json[end]) >= 0)
				end++;
			return double.TryParse(json.Substring(start, end - start), NumberStyles.Float, CultureInfo.InvariantCulture, out value);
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

		[NinjaScriptProperty]
		[Display(Name = "Show dashboard", Order = 5, GroupName = "L2Brain HUD")]
		public bool ShowDashboard { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Dashboard position", Order = 6, GroupName = "L2Brain HUD")]
		public TextPosition DashboardPosition { get; set; }

		[NinjaScriptProperty]
		[Range(1, 60)]
		[Display(Name = "Heartbeat seconds", Order = 7, GroupName = "L2Brain")]
		public int HeartbeatSeconds { get; set; }

		[NinjaScriptProperty]
		[Range(3, 120)]
		[Display(Name = "Status stale seconds", Order = 8, GroupName = "L2Brain HUD")]
		public int StatusStaleSeconds { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Enable execution bridge", Order = 9, GroupName = "L2Brain")]
		public bool EnableExecution { get; set; }
		#endregion
	}
}
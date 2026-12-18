#region Using declarations
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using System.Globalization;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using NinjaTrader.Cbi;
using NinjaTrader.Data;
using NinjaTrader.Gui.Chart;
using NinjaTrader.Gui.Tools;
using NinjaTrader.NinjaScript;
using NinjaTrader.NinjaScript.DrawingTools;
using NinjaTrader.NinjaScript.Indicators;
#endregion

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
		private readonly object statusLock = new object();
		private DateTime lastConnectAttempt = DateTime.MinValue;
		private bool handshakeComplete;
		private long droppedEvents;
		private double lastBestBid;
		private double lastBestAsk;
		private long lastExchangeTicks;
		private byte[] readBuffer = new byte[8192];
		private readonly List<byte> rxAccumulator = new List<byte>();
		private DateTime lastHeartbeatSentUtc = DateTime.MinValue;
		private DateTime lastServerStatusUtc = DateTime.MinValue;
		private DateTime lastDashRenderUtc = DateTime.MinValue;
		private ServerStatus serverStatus = new ServerStatus();
		private PredictionState activePrediction = new PredictionState();
		private bool aiSignalsEnabled = true;
		private bool chartHooksAttached;
		private Grid wpfHud;
		private Account simAccount;
		private string activeEntryOrderId = string.Empty;
		private bool inPosition;
		private double positionAvgPrice;
		private int positionQty;
		private bool isLongPosition;

		private sealed class ServerStatus
		{
			public bool TcpConnected;
			public long DepthEvents;
			public long TradeEvents;
			public string ModelStatus = "no_model";
			public string Integrity = "idle";
			public bool IntegrityOk = true;
			public string SignalState = "none";
			public string HudMode = "recording";
			public long DroppedEvents;
		}

		private sealed class PredictionState
		{
			public bool Active;
			public string OpportunityId = string.Empty;
			public string Direction = "wait";
			public double Entry;
			public double Stop;
			public double Target;
			public double PTarget;
			public double PFill;
			public long ExpiresTsMs;
		}

		private enum HudVisualState
		{
			Error,
			Recording,
			Waiting,
			TradeBuy,
			TradeSell,
			Position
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
				EnableSimExecution = false;
				RequiredSimAccount = "Sim101";
				EnableHotkeys = true;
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
				AttachChartHooks();
			}
			else if (State == State.Terminated)
			{
				SendGoodbye();
				StopSenderLoop();
				DetachChartHooks();
				DisconnectBrain();
				ClearPreviewDrawings();
				RemoveDrawObject("L2BrainHud");
			}
			else if (State == State.Realtime)
			{
				simAccount = Account.All.FirstOrDefault(a => a != null && a.Name == RequiredSimAccount);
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

		private void RenderDashboard()
		{
			ExpirePredictionIfNeeded();
			ServerStatus snap = GetStatusSnapshot();
			HudVisualState visual = ResolveHudState(snap);
			string mode = ModeLabel(snap, visual);
			string depth = snap.TcpConnected && !IsStatusStale() ? snap.DepthEvents.ToString("N0", CultureInfo.InvariantCulture) : "—";
			string trades = snap.TcpConnected && !IsStatusStale() ? snap.TradeEvents.ToString("N0", CultureInfo.InvariantCulture) : "—";
			string model = string.IsNullOrEmpty(snap.ModelStatus) ? "no_model" : snap.ModelStatus;

			string line3 = string.Format(CultureInfo.InvariantCulture, "L2 {0} | Trd {1}", depth, trades);
			string line4 = string.Format(CultureInfo.InvariantCulture, "Model {0}", model);
			string line5 = inPosition
				? string.Format(CultureInfo.InvariantCulture, "PnL {0:0.0}t", PositionPnlTicks())
				: (activePrediction.Active
					? string.Format(CultureInfo.InvariantCulture, "P(hit) {0:P0}", activePrediction.PTarget)
					: string.Empty);

			string text = string.Format(CultureInfo.InvariantCulture, "L2Brain\n{0}\n{1}\n{2}\n{3}",
				mode, line3, line4, line5).TrimEnd();

			Brush bg = BackgroundForState(visual);
			var font = new SimpleFont("Segoe UI", 10);
			Draw.TextFixed(this, "L2BrainHud", text, DashboardPosition, Brushes.White, font, bg, bg, 90);
			UpdateWpfVisibility(visual);
		}

		private static string ModeLabel(ServerStatus snap, HudVisualState visual)
		{
			switch (visual)
			{
				case HudVisualState.TradeBuy: return "TRADE BUY";
				case HudVisualState.TradeSell: return "TRADE SELL";
				case HudVisualState.Position: return "IN POSITION";
				case HudVisualState.Waiting: return "WAITING";
				case HudVisualState.Recording: return "RECORDING";
				default: return snap.DroppedEvents > 0 ? "ERROR" : "DISCONNECTED";
			}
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
					return new SolidColorBrush(Color.FromRgb(28, 78, 128));
				case HudVisualState.Position:
					return new SolidColorBrush(Color.FromRgb(70, 70, 78));
				case HudVisualState.Error:
				default:
					return new SolidColorBrush(Color.FromRgb(180, 95, 30));
			}
		}

		private HudVisualState ResolveHudState(ServerStatus snap)
		{
			if (inPosition)
				return HudVisualState.Position;
			if (!snap.TcpConnected || IsStatusStale() || !snap.IntegrityOk || snap.DroppedEvents > 0)
				return HudVisualState.Error;
			if (string.Equals(snap.HudMode, "error", StringComparison.OrdinalIgnoreCase))
				return HudVisualState.Error;
			if (activePrediction.Active && aiSignalsEnabled)
			{
				if (string.Equals(activePrediction.Direction, "long", StringComparison.OrdinalIgnoreCase))
					return HudVisualState.TradeBuy;
				if (string.Equals(activePrediction.Direction, "short", StringComparison.OrdinalIgnoreCase))
					return HudVisualState.TradeSell;
			}
			if (string.Equals(snap.HudMode, "waiting", StringComparison.OrdinalIgnoreCase))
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
					ServiceConnected = serverStatus.ServiceConnected,
					DepthEvents = serverStatus.DepthEvents,
					TradeEvents = serverStatus.TradeEvents,
					ModelStatus = serverStatus.ModelStatus,
					Integrity = serverStatus.Integrity,
					IntegrityOk = serverStatus.IntegrityOk,
					SignalState = serverStatus.SignalState,
					HudMode = serverStatus.HudMode,
					DroppedEvents = serverStatus.DroppedEvents,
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
				catch (Exception ex)
				{
					Print("L2Brain sender error: " + ex.Message);
					DisconnectBrain();
					Thread.Sleep(ReconnectSeconds * 1000);
				}
			}
		}

		private void MaybeSendHeartbeat()
		{
			if ((DateTime.UtcNow - lastHeartbeatSentUtc).TotalSeconds < HeartbeatSeconds)
				return;
			lastHeartbeatSentUtc = DateTime.UtcNow;
			long seq = Interlocked.Increment(ref localSeq);
			long tsLocal = ToUnixMs(DateTime.UtcNow);
			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"heartbeat\",\"local_seq\":{0},\"ts_local_ms\":{1}}}", seq, tsLocal);
			WriteFrame(json);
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
				{
					serverStatus.TcpConnected = false;
					serverStatus.ServiceConnected = false;
				}
				return;
			}

			if (json.IndexOf("\"prediction\"", StringComparison.Ordinal) >= 0)
			{
				ApplyPredictionJson(json);
				return;
			}

			if (!statusMsg)
				return;

			lock (statusLock)
			{
				serverStatus.TcpConnected = true;
				serverStatus.ServiceConnected = JsonBool(json, "service_connected", true);
				if (JsonTryULong(json, "depth_events", out ulong d))
					serverStatus.DepthEvents = (long)d;
				if (JsonTryULong(json, "trade_events", out ulong t))
					serverStatus.TradeEvents = (long)t;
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
				string hud = JsonString(json, "hud_mode");
				if (!string.IsNullOrEmpty(hud))
					serverStatus.HudMode = hud;
				if (JsonTryULong(json, "dropped_events", out ulong drop))
					serverStatus.DroppedEvents = (long)drop;
			}
			lastServerStatusUtc = DateTime.UtcNow;
		}

		private void ApplyPredictionJson(string json)
		{
			if (!aiSignalsEnabled)
				return;
			string oppId = JsonString(json, "opportunity_id");
			if (string.IsNullOrEmpty(oppId))
				return;
			lock (statusLock)
			{
				activePrediction.Active = true;
				activePrediction.OpportunityId = oppId;
				activePrediction.Direction = JsonString(json, "direction") ?? "wait";
				JsonTryDouble(json, "entry", out activePrediction.Entry);
				JsonTryDouble(json, "stop", out activePrediction.Stop);
				JsonTryDouble(json, "target", out activePrediction.Target);
				JsonTryDouble(json, "p_target_before_stop", out activePrediction.PTarget);
				JsonTryDouble(json, "p_fill", out activePrediction.PFill);
				JsonTryLong(json, "expires_ts_ms", out activePrediction.ExpiresTsMs);
			}
			DrawPreviewLines();
		}

		private void DrawPreviewLines()
		{
			if (!activePrediction.Active)
				return;
			RemoveDrawObject("L2BrainEN");
			RemoveDrawObject("L2BrainSL");
			RemoveDrawObject("L2BrainTP");
			Draw.HorizontalLine(this, "L2BrainEN", activePrediction.Entry, Brushes.White);
			Draw.HorizontalLine(this, "L2BrainSL", activePrediction.Stop, Brushes.Red);
			Draw.HorizontalLine(this, "L2BrainTP", activePrediction.Target, Brushes.LimeGreen);
		}

		private void ClearPreviewDrawings()
		{
			RemoveDrawObject("L2BrainEN");
			RemoveDrawObject("L2BrainSL");
			RemoveDrawObject("L2BrainTP");
			activePrediction.Active = false;
		}

		private void ExpirePredictionIfNeeded()
		{
			if (!activePrediction.Active)
				return;
			long now = ToUnixMs(DateTime.UtcNow);
			if (now >= activePrediction.ExpiresTsMs)
				ClearPreviewDrawings();
		}

		private void SendGoodbye()
		{
			if (!handshakeComplete)
				return;
			try
			{
				WriteFrame("{\"type\":\"goodbye\",\"ts_local_ms\":" + ToUnixMs(DateTime.UtcNow) + "}");
			}
			catch { }
		}

		private void SendTradeFeedback(string action)
		{
			if (!activePrediction.Active && action != "missed")
				return;
			long seq = Interlocked.Increment(ref localSeq);
			string json = string.Format(CultureInfo.InvariantCulture,
				"{{\"type\":\"trade_feedback\",\"local_seq\":{0},\"action\":\"{1}\",\"opportunity_id\":\"{2}\",\"ts_local_ms\":{3}}}",
				seq, Escape(action), Escape(activePrediction.OpportunityId), ToUnixMs(DateTime.UtcNow));
			WriteFrame(json);
		}

		private void AttachChartHooks()
		{
			if (chartHooksAttached || ChartControl == null)
				return;
			chartHooksAttached = true;
			ChartControl.Dispatcher.InvokeAsync(() =>
			{
				if (EnableHotkeys)
					ChartControl.KeyDown += OnChartKeyDown;
				BuildWpfHud();
			});
		}

		private void DetachChartHooks()
		{
			if (!chartHooksAttached || ChartControl == null)
				return;
			ChartControl.Dispatcher.InvokeAsync(() =>
			{
				if (EnableHotkeys)
					ChartControl.KeyDown -= OnChartKeyDown;
				if (wpfHud != null && ChartControl.MainGrid != null)
					ChartControl.MainGrid.Children.Remove(wpfHud);
				wpfHud = null;
			});
			chartHooksAttached = false;
		}

		private void BuildWpfHud()
		{
			if (ChartControl?.MainGrid == null || wpfHud != null)
				return;
			wpfHud = new Grid
			{
				HorizontalAlignment = HorizontalAlignment.Right,
				VerticalAlignment = VerticalAlignment.Top,
				Margin = new Thickness(6, 110, 6, 0)
			};
			var panel = new StackPanel { Orientation = Orientation.Vertical, Width = 92 };
			panel.Children.Add(MakeHudButton("ACCEPT", HandleAccept));
			panel.Children.Add(MakeHudButton("SKIP", HandleSkip));
			panel.Children.Add(MakeHudButton("EXIT", HandleExitPosition));
			wpfHud.Children.Add(panel);
			Panel.SetZIndex(wpfHud, 5000);
			ChartControl.MainGrid.Children.Add(wpfHud);
		}

		private static Button MakeHudButton(string text, RoutedEventHandler handler)
		{
			var b = new Button
			{
				Content = text,
				Height = 20,
				Margin = new Thickness(0, 1, 0, 1),
				FontSize = 9,
				Padding = new Thickness(2, 0, 2, 0)
			};
			b.Click += handler;
			return b;
		}

		private void UpdateWpfVisibility(HudVisualState state)
		{
			if (wpfHud == null || ChartControl == null)
				return;
			ChartControl.Dispatcher.InvokeAsync(() =>
			{
				if (wpfHud.Children.Count == 0)
					return;
				var panel = wpfHud.Children[0] as StackPanel;
				if (panel == null || panel.Children.Count < 3)
					return;
				var accept = panel.Children[0] as Button;
				var skip = panel.Children[1] as Button;
				var exitB = panel.Children[2] as Button;
				if (accept != null) accept.Visibility = activePrediction.Active && !inPosition ? Visibility.Visible : Visibility.Collapsed;
				if (skip != null) skip.Visibility = activePrediction.Active && !inPosition ? Visibility.Visible : Visibility.Collapsed;
				if (exitB != null) exitB.Visibility = inPosition ? Visibility.Visible : Visibility.Collapsed;
			});
		}

		private void OnChartKeyDown(object sender, KeyEventArgs e)
		{
			if (!EnableHotkeys)
				return;
			if (e.Key == Key.F8) { HandleAccept(sender, e); e.Handled = true; }
			else if (e.Key == Key.F9) { HandleSkip(sender, e); e.Handled = true; }
			else if (e.Key == Key.F10) { aiSignalsEnabled = false; ClearPreviewDrawings(); e.Handled = true; }
			else if (e.Key == Key.F11) { HandleExitPosition(sender, e); e.Handled = true; }
		}

		private void HandleAccept(object sender, RoutedEventArgs e)
		{
			if (!activePrediction.Active || inPosition)
				return;
			if (IsSignalStale())
			{
				SendTradeFeedback("missed");
				ClearPreviewDrawings();
				return;
			}
			SendTradeFeedback("accepted");
			if (EnableSimExecution)
				SubmitSimEntry();
			ClearPreviewDrawings();
		}

		private void HandleSkip(object sender, RoutedEventArgs e)
		{
			if (!activePrediction.Active)
				return;
			SendTradeFeedback("rejected");
			ClearPreviewDrawings();
		}

		private void HandleExitPosition(object sender, RoutedEventArgs e)
		{
			if (!inPosition || !EnableSimExecution)
				return;
			FlattenSimPosition();
		}

		private bool IsSignalStale() => ToUnixMs(DateTime.UtcNow) >= activePrediction.ExpiresTsMs;

		private double PositionPnlTicks()
		{
			if (!inPosition || Instrument == null || positionQty == 0)
				return 0;
			double last = Close[0];
			double diff = isLongPosition ? last - positionAvgPrice : positionAvgPrice - last;
			return diff / Instrument.MasterInstrument.TickSize;
		}

		private void SubmitSimEntry()
		{
			if (simAccount == null || Instrument == null)
			{
				Print("L2Brain: Sim101 account required for execution.");
				return;
			}
			if (simAccount.Name != RequiredSimAccount)
			{
				Print("L2Brain: blocked — execution restricted to " + RequiredSimAccount);
				return;
			}
			if (string.Equals(activePrediction.Direction, "long", StringComparison.OrdinalIgnoreCase))
			{
				var order = simAccount.CreateOrder(Instrument, OrderAction.Buy, OrderType.Limit, TimeInForce.Day,
					1, activePrediction.Entry, 0, string.Empty, "L2BrainEntry", null);
				simAccount.Submit(new[] { order });
				inPosition = true;
				isLongPosition = true;
				positionAvgPrice = activePrediction.Entry;
				positionQty = 1;
			}
			else if (string.Equals(activePrediction.Direction, "short", StringComparison.OrdinalIgnoreCase))
			{
				var order = simAccount.CreateOrder(Instrument, OrderAction.SellShort, OrderType.Limit, TimeInForce.Day,
					1, activePrediction.Entry, 0, string.Empty, "L2BrainEntry", null);
				simAccount.Submit(new[] { order });
				inPosition = true;
				isLongPosition = false;
				positionAvgPrice = activePrediction.Entry;
				positionQty = 1;
			}
		}

		private void FlattenSimPosition()
		{
			if (simAccount == null || Instrument == null || !inPosition)
				return;
			OrderAction exit = isLongPosition ? OrderAction.Sell : OrderAction.BuyToCover;
			var order = simAccount.CreateOrder(Instrument, exit, OrderType.Market, TimeInForce.Day,
				positionQty, 0, 0, string.Empty, "L2BrainExit", null);
			simAccount.Submit(new[] { order });
			inPosition = false;
			positionQty = 0;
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
			while (end < json.Length && (char.IsDigit(json[end]) || json[end] == '.' || json[end] == '-'))
				end++;
			return double.TryParse(json.Substring(start, end - start), NumberStyles.Float, CultureInfo.InvariantCulture, out value);
		}

		private static bool JsonTryLong(string json, string key, out long value)
		{
			value = 0;
			if (!JsonTryULong(json, key, out ulong u))
				return false;
			value = (long)u;
			return true;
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
			rxAccumulator.Clear();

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
			lock (statusLock)
			{
				serverStatus.TcpConnected = false;
				serverStatus.ServiceConnected = false;
			}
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
		[Display(Name = "Enable sim execution (default off)", Order = 9, GroupName = "L2Brain Execution")]
		public bool EnableSimExecution { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Required sim account", Order = 10, GroupName = "L2Brain Execution")]
		public string RequiredSimAccount { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Enable hotkeys F8-F11", Order = 11, GroupName = "L2Brain HUD")]
		public bool EnableHotkeys { get; set; }
		#endregion
	}
}
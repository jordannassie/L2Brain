#region Using declarations
using System;
using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using NinjaTrader.Cbi;
using NinjaTrader.NinjaScript;
using NinjaTrader.NinjaScript.Indicators;
using NinjaTrader.NinjaScript.Strategies;
#endregion

namespace NinjaTrader.NinjaScript.Strategies
{
	/// <summary>
	/// Optional Sim101-only execution for L2Brain. Disabled by default.
	/// Requires L2Brain indicator on the same chart. NT8 compile/verification required on Windows.
	/// </summary>
	public class L2BrainSim : Strategy
	{
		private string lastOppId = string.Empty;

		protected override void OnStateChange()
		{
			if (State == State.SetDefaults)
			{
				Description = "L2Brain Sim101 execution (manual accept, disabled by default).";
				Name = "L2BrainSim";
				Calculate = Calculate.OnEachTick;
				EntriesPerDirection = 1;
				EntryHandling = EntryHandling.AllEntries;
				IsExitOnSessionCloseStrategy = true;
				IncludeCommission = true;
				Slippage = 1;
				EnableL2BrainExecution = false;
				AccountNameRestriction = "Sim101";
			}
			else if (State == State.Configure)
			{
				L2BrainRuntime.EnableExecution = EnableL2BrainExecution;
			}
			else if (State == State.Realtime)
			{
				if (!IsSim101Account())
				{
					Print("L2BrainSim: restricted to Sim101 — strategy disabled.");
					EnableL2BrainExecution = false;
					L2BrainRuntime.EnableExecution = false;
				}
			}
		}

		protected override void OnBarUpdate()
		{
			if (!EnableL2BrainExecution || !IsSim101Account())
				return;

			if (L2BrainRuntime.HasOpenPosition)
				return;

			if (L2BrainRuntime.SignalsDisabled)
				return;

			string opp = L2BrainRuntime.ActiveOpportunityId ?? string.Empty;
			if (string.IsNullOrEmpty(opp) || opp != lastOppId)
				lastOppId = opp;

			// Orders submitted only via AcceptTrade() after explicit user action (F8 / ACCEPT).
		}

		public void AcceptTrade()
		{
			if (!EnableL2BrainExecution || !IsSim101Account() || L2BrainRuntime.SignalsDisabled)
				return;
			string opp = L2BrainRuntime.ActiveOpportunityId;
			if (string.IsNullOrEmpty(opp) || opp == lastOppId && Position.MarketPosition != MarketPosition.Flat)
				return;
			if (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() >= L2BrainRuntime.PreviewExpiresMs)
				return;

			lastOppId = opp;
			if (L2BrainRuntime.UiState == "TRADE_BUY")
				EnterLong();
			else if (L2BrainRuntime.UiState == "TRADE_SELL")
				EnterShort();
		}

		public void ExitL2BrainTrade()
		{
			if (Position.MarketPosition == MarketPosition.Long)
				ExitLong();
			else if (Position.MarketPosition == MarketPosition.Short)
				ExitShort();
			L2BrainRuntime.HasOpenPosition = false;
		}

		private bool IsSim101Account()
		{
			try
			{
				return Account != null && Account.Name != null
					&& Account.Name.IndexOf(AccountNameRestriction, StringComparison.OrdinalIgnoreCase) >= 0;
			}
			catch { return false; }
		}

		[NinjaScriptProperty]
		[Display(Name = "Enable L2Brain execution", Order = 1, GroupName = "L2Brain")]
		public bool EnableL2BrainExecution { get; set; }

		[NinjaScriptProperty]
		[Display(Name = "Sim account match", Order = 2, GroupName = "L2Brain")]
		public string AccountNameRestriction { get; set; }
	}
}
# NinjaTrader 8 — L2Brain indicator

1. Copy `Indicators/L2Brain.cs` to:
   `%USERPROFILE%\Documents\NinjaTrader 8\bin\Custom\Indicators\L2Brain.cs`
2. Open NinjaTrader → **New** → **NinjaScript Editor** → press **F5** to compile.
3. On a chart with **Level II** data, add indicator **L2Brain**.
4. Ensure the Python service is running (`scripts\start.bat`) before enabling the indicator.

NinjaScript **must be compiled on Windows** in your NT8 install; compilation is not verified from macOS CI.
// Imports the candles into a new AmiBroker database and backtests them.
// cscript run.js DATABASE CANDLES INSTRUMENTS RUNS TRADES
var args = WScript.Arguments, files = new ActiveXObject("Scripting.FileSystemObject");
var here = files.GetParentFolderName(WScript.ScriptFullName) + "\\";
var app = new ActiveXObject("Broker.Application");
WScript.Echo("ready " + app.Version);
app.LoadDatabase(args(0));
if (app.DatabasePath.toLowerCase() != args(0).toLowerCase() || app.Stocks.Count) throw new Error("The database is not new");
var names = [];
if (args(2) == "1") names.push("BTCUSDT.csv");
else for (var each = new Enumerator(files.GetFolder(args(1)).Files); !each.atEnd(); each.moveNext()) names.push(each.item().Name);
names.sort();
for (var i = 0; i < Math.min(names.length, args(2)); i++) app.Import(0, args(1) + "\\" + names[i], here + "candles.format");
WScript.Echo("imported " + app.Stocks.Count);
var analysis = app.AnalysisDocs.Open(here + "crossover.apx");
for (var run = 0; run < args(3); run++) {
  if (!analysis.Run(2)) throw new Error("The backtest did not start");
  while (analysis.IsBusy) WScript.Sleep(1);
  WScript.Echo("run");
}
analysis.Export(args(4));
analysis.Close();
WScript.Echo("done");

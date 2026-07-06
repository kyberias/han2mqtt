using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Client;

namespace han2mqtt
{
    enum Medium
    {
        Abstract = 0,
        Electricity = 1,
        Heat = 6,
        Gas = 7,
        Water = 8
    }

    enum Electricity
    {
        ActivePowerPlus=1,
        ActivePowerMinus=2,
        ReactivePowerPlus=3,
        ReactivePowerMinus=4,
        ReactivePowerQI=5,
        ReactivePowerQII=6,
        ReactivePowerQIII=7,
        ReactivePowerQIV=8,
        ApparentPowerPlus=9,
        ApparentPowerMinus=10,
        Current=11,
        Voltage=12,
        PowerFactor=13,
        SupplyFrequency=14,
        ActivePower = 15,
        ActivePower2 = 15,
        ActivePowerQI = 15,
        ActivePowerQII = 15,
        ActivePowerQIII = 15,
        ActivePowerQIV = 15,

        L1ActivePowerPlus = 21,
        L1ActivePowerMinus=22,
        L1ReactivePowerPlus=23,
        L1ReactivePowerMinus=24,
        L1ReactivePowerQI=25,
        L1ReactivePowerQII=26,
        L1ReactivePowerQIII=27,
        L1ReactivePowerQIV=28,
        L1ApparentPowerPlus = 29,
        L1ApparentPowerMinus = 30,
        L1Current = 31,
        L1Voltage = 32,
        L1PowerFactor = 33,
        L1SupplyFrequency = 34,
        L1ActivePower = 35,
        L1ActivePower2 = 36,
        L1ActivePowerQI = 37,
        L1ActivePowerQII = 38,
        L1ActivePowerQIII = 39,
        L1ActivePowerQIV = 40,

        L2ActivePowerPlus = 41,
        L2ActivePowerMinus = 42,
        L2ReactivePowerPlus = 43,
        L2ReactivePowerMinus = 44,
        L2ReactivePowerQI = 45,
        L2ReactivePowerQII = 46,
        L2ReactivePowerQIII = 47,
        L2ReactivePowerQIV = 48,
        L2ApparentPowerPlus = 49,
        L2ApparentPowerMinus = 50,
        L2Current = 51,
        L2Voltage = 52,
        L2PowerFactor = 53,
        L2SupplyFrequency = 54,
        L2ActivePower = 55,
        L2ActivePower2 = 56,
        L2ActivePowerQI = 57,
        L2ActivePowerQII = 58,
        L2ActivePowerQIII = 59,
        L2ActivePowerQIV = 60,

        L3ActivePowerPlus = 61,
        L3ActivePowerMinus = 62,
        L3ReactivePowerPlus = 63,
        L3ReactivePowerMinus = 64,
        L3ReactivePowerQI = 65,
        L3ReactivePowerQII = 66,
        L3ReactivePowerQIII = 67,
        L3ReactivePowerQIV = 68,
        L3ApparentPowerPlus = 69,
        L3ApparentPowerMinus = 70,
        L3Current = 71,
        L3Voltage = 72,
        L3PowerFactor = 73,
        L3SupplyFrequency = 74,
        L3ActivePower = 75,
        L3ActivePower2 = 76,
        L3ActivePowerQI = 77,
        L3ActivePowerQII = 78,
        L3ActivePowerQIII = 79,
        L3ActivePowerQIV = 80,
    }

    enum Quantity
    {
        BillingPeriodAverage=0,// (since last reset)
        CumulativeMinimum=1,
        CumulativeMaximum=2,
        Minimum=3,
        CurrentAverage=4,
        LastAverage=5,
        Maximum=6,
        InstantaneousValue=7,
        TimeIntegral1=8,
        TimeIntegral2=9,
        TimeIntegral3=10
    }

    internal class Program : IHostedService
    {
        static async Task Main(string[] args)
        {
            var builder = Host.CreateDefaultBuilder(args)
                .ConfigureServices((hostContext, services) =>
                {
                    services.AddLogging();
                    services.AddHostedService<Program>();
                })
                .ConfigureAppConfiguration((hostingContext, config) =>
                {
                    var env = hostingContext.HostingEnvironment;
                    config.AddCommandLine(args);
                    config.AddEnvironmentVariables();
                    config.AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);
                    config.AddJsonFile($"appsettings.{env.EnvironmentName}.json", optional: true, reloadOnChange: true);
                });

            await builder.Build().RunAsync();
        }

        private readonly IConfiguration config;
        private ILogger<Program> log;

        public Program(IConfiguration config, ILogger<Program> log)
        {
            this.config = config;
            this.log = log;
        }

        async Task<IMqttClient> Reconnect(CancellationToken cancellationToken)
        {
            var login = config["mqtt:username"];
            var password = config["mqtt:password"];
            var server = config["mqtt:broker"];

            var mqttOptions = new MqttClientOptionsBuilder()
                .WithClientId("han2mqtt")
                .WithTcpServer(server)
                .WithCredentials(login, password)
                .Build();

            var mqttFactory = new MqttFactory();
            var mqttClient = mqttFactory.CreateMqttClient();

            while (true)
            {
                try
                {
                    Console.WriteLine("Connecting to MQTT broker");
                    await mqttClient.ConnectAsync(mqttOptions, cancellationToken);
                }
                catch (Exception ex)
                {
                    Console.WriteLine(ex.Message);
                    Console.WriteLine("Connection failed. Retrying in 5 sec.");
                    await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken);
                    continue;
                }

                return mqttClient;
            }
        }

        // state class: total_increasing   SensorStateClass.TOTAL_INCREASING
        // device_class: energy
        // unit_of_measurement: kWh

        //A correct unit.
        // A correct state_class.
        // A correct device_class.

        async Task AutoConfig(IMqttClient client, string mqttTopicRoot, CancellationToken cancel)
        {
            var deviceSerialNumber = "ABC123";
            var device = new
            {
                manufacturer = "Aidon",
                name = "Aidon 7534 Energy Service Device",
                model = "7534",
                identifiers = new[]
                {
                    "Aidon7534" + deviceSerialNumber
                }
            };

            var uniqueId = $"Aidon7534" + deviceSerialNumber;
            var energyAutoConfig = new
            {
                platform = "sensor",
                state_topic = mqttTopicRoot + "/Electricity/ActivePowerPlusTimeIntegral1",
                state_class = "total_increasing",
                device_class = "energy",
                value_template = "{{ value }}",
                unit_of_measurement = "kWh",
                name = "Active Power Time Integral",
                unique_id = uniqueId + "ActivePowerPlusTimeIntegral1",
            };

            var energyOutAutoConfig = new
            {
                platform = "sensor",
                state_topic = mqttTopicRoot + "/Electricity/ActivePowerMinusTimeIntegral1",
                state_class = "total_increasing",
                device_class = "energy",
                value_template = "{{ value }}",
                unit_of_measurement = "kWh",
                name = "Active Power Minus Time Integral",
                unique_id = uniqueId + "ActivePowerMinusTimeIntegral1",
            };

            var powerAutoConfig = new
            {
                platform = "sensor",
                state_topic = mqttTopicRoot + "/Electricity/ActivePowerPlusInstantaneousValue",
                state_class = "measurement",
                device_class = "power",
                value_template = "{{ value }}",
                unit_of_measurement = "kW",
                name = "Active Power",
                unique_id = uniqueId + "ActivePowerPlusInstantaneousValue",
            };

            var powerMinusAutoConfig = new
            {
                platform = "sensor",
                state_topic = mqttTopicRoot + "/Electricity/ActivePowerMinusInstantaneousValue",
                state_class = "measurement",
                device_class = "power",
                value_template = "{{ value }}",
                unit_of_measurement = "kW",
                name = "Active Power Minus",
                unique_id = uniqueId + "ActivePowerMinusInstantaneousValue",
            };

            var configTopic = $"homeassistant/device/{uniqueId}/config";

            var deviceDiscoveryPayload = new
            {
                device,
                origin = new
                {
                    name = "han2mqtt",
                    sw_version = "0.1",
                    url = "https://example.com"
                },
                components = new
                {
                    Aidon7534ActivePowerPlusTimeIntegral1 = energyAutoConfig,
                    Aidon7534ActivePowerMinusTimeIntegral1 = energyOutAutoConfig,
                    Aidon7534ActivePowerPlus = powerAutoConfig,
                    Aidon7534ActivePowerMinus = powerMinusAutoConfig
                }
            };

            await client.PublishAsync(new MqttApplicationMessage
            {
                Topic = configTopic,
                Payload = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(deviceDiscoveryPayload)),
                Retain = true
            }, cancel);
        }

        async Task Run(CancellationToken cancel)
        {
            var client = await Reconnect(cancel);

            await AutoConfig(client, "power/Aidon7534", cancel);

            //client.PublishAsync(new MqttApplicationMessage())

            var server = config["server"];
            var port = int.Parse(config["port"]);

            var readTask = ConnectAndRead(server, port, cancel);

            // 1-0:41.7.0(1234.123*kW)
            var re = new Regex("(?<medium>\\d)-(?<channel>\\d):(?<type>\\d+)\\.(?<quantity>\\d)\\.\\d(?<value>\\((\\d+(\\.\\d+)))(?<units>\\*.+)\\)");

            while (!cancel.IsCancellationRequested)
            {
                while (!client.IsConnected)
                {
                    try
                    {
                        client = await Reconnect(cancel);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                    catch (Exception ex)
                    {
                        log.LogError(ex, "Reconnect failed. Retrying");
                        await Task.Delay(TimeSpan.FromSeconds(30), cancel);
                    }
                }

                var str = await readBuffer.ReceiveAsync(cancel);
                //Console.WriteLine(str);

                var parts = str.Split('\n');

                foreach (var line in parts)
                {
                    var match = re.Match(line);
                    if (match.Success)
                    {
                        var medium = (Medium)int.Parse(match.Groups["medium"].Value);
                        var channel = int.Parse(match.Groups["channel"].Value);
                        var type = (Electricity)int.Parse(match.Groups["type"].Value);
                        var quantity = (Quantity)int.Parse(match.Groups["quantity"].Value);
                        var value = match.Groups["value"].Value.TrimStart('(');
                        var numberParsed = double.TryParse(value, CultureInfo.InvariantCulture, out var quantityParsed);
                        var units = match.Groups["units"].Value.TrimStart('*');

                        try
                        {
                            await client.PublishStringAsync($"power/Aidon7534/{medium}/{type}{quantity}",
                                string.Create(CultureInfo.InvariantCulture, $"{quantityParsed}"),
                                cancellationToken: cancel);
                        }
                        catch (Exception ex)
                        {
                            log.LogError(ex, "Publish failed. Reconnect.");
                        }

                        Console.WriteLine($"{line} {type} {quantity}");
                    }
                    else
                    {
                        Console.WriteLine(line);
                    }
                }
            }
        }

        private BufferBlock<string> readBuffer = new();

        async Task ConnectAndRead(string host, int port, CancellationToken cancel)
        {
            TcpClient client = new TcpClient();

            await client.ConnectAsync(host, port, cancel);

            var stream = client.GetStream();
            var buffer = new byte[1024];

            while (true)
            {
                var len = await stream.ReadAsync(buffer, 0, buffer.Length, cancel);

                if (len > 0)
                {
                    await readBuffer.SendAsync(Encoding.ASCII.GetString(buffer, 0, len), cancel);
                }
            }
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            return Run(cancellationToken);
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }
    }
}

import {
  AudioCodec,
  CommandResult,
  CommandType,
  Device,
  ErrorCode,
  ParamType,
  Picture,
  PropertyName,
  PropertyValue,
  Station,
  StreamMetadata,
  VideoCodec,
  AlarmEvent,
  SmartSafeAlarm911Event,
  SmartSafeShakeAlarmEvent,
  TalkbackStream,
  Schedule,
  DatabaseReturnCode,
  DatabaseQueryLatestInfo,
  DatabaseQueryLocal,
  DatabaseCountByDate,
} from "eufy-security-client";
import { Readable } from "stream";
import { randomUUID } from "node:crypto";
import { ILogObj, Logger } from "tslog";
import nodemailer from "nodemailer";

import { JSONValue, OutgoingEvent } from "./outgoing_message.js";
import { dumpStation } from "./station/state.js";
import { StationEvent } from "./station/event.js";
import { dumpDevice } from "./device/state.js";
import { DeviceEvent } from "./device/event.js";
import { DriverEvent } from "./driver/event.js";
import { Client, ClientsController } from "./server.js";
import { StationCommand } from "./station/command.js";
import { DeviceCommand } from "./device/command.js";
import { maxSchemaVersion as internalSchemaVersion } from "./const.js";
import { DeviceMessageHandler } from "./device/message_handler.js";
import { DriverMessageHandler } from "./driver/message_handler.js";
import { convertCamelCaseToSnakeCase } from "./utils.js";
import { deliverEmailWithRetry, EmailDeliveryError } from "./email_delivery.js";

interface PendingNotification {
  id: string;
  eventType: string;
  device: Device;
  extra?: any;
  timeout?: NodeJS.Timeout;
  queuedAt: number;
  snapshotPath?: string;
  snapshotTimeMs?: number;
}

export interface EmailNotificationOptions {
  senderEmail: string;
  recipientEmail: string;
  smtpHost: string;
  smtpPort: number;
  smtpPassword: string;
  smtpUser?: string; // Optional: for SMTP auth if different from senderEmail
  smtpConnectionTimeoutMs?: number;
  smtpGreetingTimeoutMs?: number;
  smtpSocketTimeoutMs?: number;
  smtpMaxAttempts?: number;
  smtpRetryDelayMs?: number;
}

type NormalizedEmailNotificationOptions = EmailNotificationOptions &
  Required<
    Pick<
      EmailNotificationOptions,
      | "smtpConnectionTimeoutMs"
      | "smtpGreetingTimeoutMs"
      | "smtpSocketTimeoutMs"
      | "smtpMaxAttempts"
      | "smtpRetryDelayMs"
    >
  >;

const positiveInteger = (
  value: number | undefined,
  fallback: number,
): number =>
  value !== undefined && Number.isInteger(value) && value > 0
    ? value
    : fallback;

const nonNegativeInteger = (
  value: number | undefined,
  fallback: number,
): number =>
  value !== undefined && Number.isInteger(value) && value >= 0
    ? value
    : fallback;

export class EventForwarder {
  private pendingNotifications: Map<string, PendingNotification[]> = new Map();
  private options: NormalizedEmailNotificationOptions;
  // Station snapshot paths embed the event time in the station's local zone
  // (e.g. /zx/emmcdata/Camera02/202606/20260612032148/snapshort.jpg).
  private snapshotTimeZone: string =
    process.env.EUFY_SNAPSHOT_TIMEZONE || "Asia/Jerusalem";
  private snapshotMaxAgeMs: number =
    Number(process.env.EUFY_SNAPSHOT_MAX_AGE_SECONDS || 300) * 1000;
  private cloudRefreshCooldownMs: number =
    Number(process.env.EUFY_CLOUD_REFRESH_COOLDOWN_SECONDS || 600) * 1000;
  private lastCloudRefreshAt = 0;

  /**
   * @param clients
   * @param logger
   * @param options - Email and SMTP configuration
   */
  constructor(
    private clients: ClientsController,
    private logger: Logger<ILogObj>,
    options: EmailNotificationOptions,
  ) {
    this.options = {
      ...options,
      smtpConnectionTimeoutMs: positiveInteger(
        options.smtpConnectionTimeoutMs,
        10_000,
      ),
      smtpGreetingTimeoutMs: positiveInteger(
        options.smtpGreetingTimeoutMs,
        10_000,
      ),
      smtpSocketTimeoutMs: positiveInteger(options.smtpSocketTimeoutMs, 30_000),
      smtpMaxAttempts: positiveInteger(options.smtpMaxAttempts, 3),
      smtpRetryDelayMs: nonNegativeInteger(options.smtpRetryDelayMs, 5_000),
    };
  }

  private tzOffsetMs(epochMs: number, timeZone: string): number {
    const parts = new Intl.DateTimeFormat("en-US", {
      timeZone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
    }).formatToParts(new Date(epochMs));
    const get = (type: string): number =>
      Number(parts.find((part) => part.type === type)?.value);
    const asUtc = Date.UTC(
      get("year"),
      get("month") - 1,
      get("day"),
      get("hour"),
      get("minute"),
      get("second"),
    );
    return asUtc - epochMs;
  }

  /**
   * Extract the event timestamp embedded in a station snapshot path
   * (a 14-digit YYYYMMDDhhmmss run, in the station's local time zone).
   */
  private parseSnapshotTimeMs(path: string): number | undefined {
    const matches = path.match(/\d{14}/g);
    if (!matches?.length) {
      return undefined;
    }
    const stamp = matches[matches.length - 1];
    const year = Number(stamp.slice(0, 4));
    const month = Number(stamp.slice(4, 6));
    const day = Number(stamp.slice(6, 8));
    const hour = Number(stamp.slice(8, 10));
    const minute = Number(stamp.slice(10, 12));
    const second = Number(stamp.slice(12, 14));
    if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23) {
      return undefined;
    }
    try {
      const naive = Date.UTC(year, month - 1, day, hour, minute, second);
      let epoch = naive - this.tzOffsetMs(naive, this.snapshotTimeZone);
      epoch = naive - this.tzOffsetMs(epoch, this.snapshotTimeZone);
      return epoch;
    } catch (error) {
      this.logger.error(
        `Unable to parse snapshot timestamp from path ${path}`,
        error,
      );
      return undefined;
    }
  }

  /**
   * The device picture pointer can freeze when cloud push delivery stalls
   * (expired pushthumb URLs stop property updates); a cloud data refresh
   * re-reads device state from the HTTP API and un-sticks it.
   */
  private requestCloudRefresh(reason: string): void {
    const now = Date.now();
    if (now - this.lastCloudRefreshAt < this.cloudRefreshCooldownMs) {
      return;
    }
    this.lastCloudRefreshAt = now;
    const driver = this.clients.driver as any;
    if (typeof driver.refreshCloudData !== "function") {
      this.logger.warn(
        `Cloud refresh requested (${reason}) but driver.refreshCloudData is unavailable`,
      );
      return;
    }
    this.logger.warn(`Requesting cloud data refresh: ${reason}`);
    Promise.resolve(driver.refreshCloudData()).catch((error: any) => {
      this.logger.error("Cloud data refresh failed", error);
    });
  }

  public start(): void {
    this.clients.driver.on("tfa request", () => {
      DriverMessageHandler.tfa = true;
      this.forwardEvent(
        {
          source: "driver",
          event: DriverEvent.verifyCode,
        },
        0,
      );
    });

    this.clients.driver.on("captcha request", (id: string, captcha: string) => {
      DriverMessageHandler.captchaId = id;
      DriverMessageHandler.captcha = captcha;
      this.forwardEvent(
        {
          source: "driver",
          event: DriverEvent.captchaRequest,
          captchaId: id,
          captcha: captcha,
        },
        7,
      );
    });

    this.clients.driver.on("connect", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.connected,
        }),
      );
    });

    this.clients.driver.on("close", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.disconnected,
        }),
      );
    });

    this.clients.driver.on("push connect", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.pushConnected,
        }),
      );
    });

    this.clients.driver.on("push close", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.pushDisconnected,
        }),
      );
    });

    this.clients.driver.on("mqtt connect", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.mqttConnected,
        }),
      );
    });

    this.clients.driver.on("mqtt close", () => {
      this.clients.clients.forEach((client) =>
        this.sendEvent(client, {
          source: "driver",
          event: DriverEvent.mqttDisconnected,
        }),
      );
    });

    this.clients.driver.on("connection error", (error: Error) => {
      this.forwardEvent(
        {
          source: "driver",
          event: DriverEvent.connectionError,
          error: error,
        },
        14,
      );
    });

    this.clients.driver.on("station removed", (station: Station) => {
      this.clients.clients.forEach((client) => {
        if (client.schemaVersion <= 12) {
          this.sendEvent(client, {
            source: "station",
            event: StationEvent.stationRemoved,
            station: dumpStation(station, client.schemaVersion) as JSONValue,
          });
        } else {
          this.sendEvent(client, {
            source: "station",
            event: StationEvent.stationRemoved,
            station: station.getSerial(),
          });
        }
      });
    });

    this.clients.driver.on("device removed", (device: Device) => {
      this.clients.clients.forEach((client) => {
        if (client.schemaVersion <= 12) {
          this.sendEvent(client, {
            source: "device",
            event: DeviceEvent.deviceRemoved,
            device: dumpDevice(device, client.schemaVersion) as JSONValue,
          });
        } else {
          this.sendEvent(client, {
            source: "device",
            event: DeviceEvent.deviceRemoved,
            device: device.getSerial(),
          });
        }
      });
    });

    this.clients.driver
      .getStations()
      .then((stations: Station[]) => {
        stations.forEach((station) => {
          this.setupStation(station);
        });
      })
      .catch()
      .finally(() => {
        this.clients.driver.on("station added", (station: Station) => {
          this.clients.clients.forEach((client) => {
            if (client.schemaVersion <= 12) {
              this.sendEvent(client, {
                source: "station",
                event: StationEvent.stationAdded,
                station: dumpStation(
                  station,
                  client.schemaVersion,
                ) as JSONValue,
              });
            } else {
              this.sendEvent(client, {
                source: "station",
                event: StationEvent.stationAdded,
                station: station.getSerial(),
              });
            }
          });
          this.setupStation(station);
        });
      });

    this.clients.driver
      .getDevices()
      .then((devices: Device[]) => {
        devices.forEach((device) => {
          this.setupDevice(device);
        });
      })
      .catch()
      .finally(() => {
        this.clients.driver.on("device added", (device: Device) => {
          this.clients.clients.forEach((client) => {
            if (client.schemaVersion <= 12) {
              this.sendEvent(client, {
                source: "device",
                event: DeviceEvent.deviceAdded,
                device: dumpDevice(device, client.schemaVersion) as JSONValue,
              });
            } else {
              this.sendEvent(client, {
                source: "device",
                event: DeviceEvent.deviceAdded,
                device: device.getSerial(),
              });
            }
          });
          this.setupDevice(device);
        });
      });

    this.clients.driver.on(
      "station livestream start",
      (
        station: Station,
        device: Device,
        metadata: StreamMetadata,
        videostream: Readable,
        audiostream: Readable,
      ) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.receiveLivestream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 2) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.livestreamStarted,
                serialNumber: serialNumber,
              });
            }
          });
        videostream.on("data", (chunk: Buffer) => {
          this.clients.clients
            .filter(
              (cl) =>
                cl.receiveLivestream[serialNumber] === true && cl.isConnected,
            )
            .forEach((client) => {
              if (client.schemaVersion >= 2) {
                client.sendEvent({
                  source: "device",
                  event: DeviceEvent.livestreamVideoData,
                  serialNumber: serialNumber,
                  buffer: chunk as unknown as JSONValue,
                  metadata: {
                    videoCodec: VideoCodec[metadata.videoCodec],
                    videoFPS: metadata.videoFPS,
                    videoHeight: metadata.videoHeight,
                    videoWidth: metadata.videoWidth,
                  },
                });
              }
            });
        });
        audiostream.on("data", (chunk: Buffer) => {
          this.clients.clients
            .filter(
              (cl) =>
                cl.receiveLivestream[serialNumber] === true && cl.isConnected,
            )
            .forEach((client) => {
              if (client.schemaVersion >= 2) {
                client.sendEvent({
                  source: "device",
                  event: DeviceEvent.livestreamAudioData,
                  serialNumber: serialNumber,
                  buffer: chunk as unknown as JSONValue,
                  metadata: {
                    audioCodec: AudioCodec[metadata.audioCodec],
                  },
                });
              }
            });
        });
      },
    );

    this.clients.driver.on(
      "station livestream stop",
      (station: Station, device: Device) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.receiveLivestream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 2) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.livestreamStopped,
                serialNumber: serialNumber,
              });
            }
            client.receiveLivestream[serialNumber] = false;
            DeviceMessageHandler.removeStreamingDevice(
              station.getSerial(),
              client,
            );
          });
      },
    );

    this.clients.driver.on(
      "station download start",
      (
        station: Station,
        device: Device,
        metadata: StreamMetadata,
        videostream: Readable,
        audiostream: Readable,
      ) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.receiveDownloadStream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 3) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.downloadStarted,
                serialNumber: serialNumber,
              });
            }
          });
        videostream.on("data", (chunk: Buffer) => {
          this.clients.clients
            .filter(
              (cl) =>
                cl.receiveDownloadStream[serialNumber] === true &&
                cl.isConnected,
            )
            .forEach((client) => {
              if (client.schemaVersion >= 3) {
                client.sendEvent({
                  source: "device",
                  event: DeviceEvent.downloadVideoData,
                  serialNumber: serialNumber,
                  buffer: chunk as unknown as JSONValue,
                  metadata: {
                    videoCodec: VideoCodec[metadata.videoCodec],
                    videoFPS: metadata.videoFPS,
                    videoHeight: metadata.videoHeight,
                    videoWidth: metadata.videoWidth,
                  },
                });
              }
            });
        });
        audiostream.on("data", (chunk: Buffer) => {
          this.clients.clients
            .filter(
              (cl) =>
                cl.receiveDownloadStream[serialNumber] === true &&
                cl.isConnected,
            )
            .forEach((client) => {
              if (client.schemaVersion >= 3) {
                client.sendEvent({
                  source: "device",
                  event: DeviceEvent.downloadAudioData,
                  serialNumber: serialNumber,
                  buffer: chunk as unknown as JSONValue,
                  metadata: {
                    audioCodec: AudioCodec[metadata.audioCodec],
                  },
                });
              }
            });
        });
      },
    );

    this.clients.driver.on(
      "station download finish",
      (station: Station, device: Device) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.receiveDownloadStream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 3) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.downloadFinished,
                serialNumber: serialNumber,
              });
            }
            client.receiveDownloadStream[serialNumber] = false;
            DeviceMessageHandler.removeDownloadingDevice(
              station.getSerial(),
              client,
            );
          });
      },
    );

    this.clients.driver.on(
      "station rtsp livestream start",
      (station: Station, device: Device) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter((cl) => cl.isConnected)
          .forEach((client) => {
            if (client.schemaVersion >= 6) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.rtspLivestreamStarted,
                serialNumber: serialNumber,
              });
            }
          });
      },
    );

    this.clients.driver.on(
      "station rtsp livestream stop",
      (station: Station, device: Device) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter((cl) => cl.isConnected)
          .forEach((client) => {
            if (client.schemaVersion >= 6) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.rtspLivestreamStopped,
                serialNumber: serialNumber,
              });
            }
          });
      },
    );

    this.clients.driver.on(
      "user added",
      (device: Device, username: string, schedule?: Schedule) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userAdded,
            serialNumber: device.getSerial(),
            username: username,
            schedule: schedule,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "user deleted",
      (device: Device, username: string) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userDeleted,
            serialNumber: device.getSerial(),
            username: username,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "user error",
      (device: Device, username: string, error: Error) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userError,
            serialNumber: device.getSerial(),
            username: username,
            error: error,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "user username updated",
      (device: Device, username: string) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userUsernameUpdated,
            serialNumber: device.getSerial(),
            username: username,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "user schedule updated",
      (device: Device, username: string, schedule: Schedule) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userScheduleUpdated,
            serialNumber: device.getSerial(),
            username: username,
            schedule: schedule,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "user passcode updated",
      (device: Device, username: string) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.userPasscodeUpdated,
            serialNumber: device.getSerial(),
            username: username,
          },
          13,
        );
      },
    );

    this.clients.driver.on(
      "station talkback start",
      (station: Station, device: Device, talkbackStream: TalkbackStream) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.sendTalkbackStream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 13) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.talkbackStarted,
                serialNumber: serialNumber,
              });
            }
          });
        DeviceMessageHandler.talkbackStream = talkbackStream;
      },
    );

    this.clients.driver.on(
      "station talkback stop",
      (station: Station, device: Device) => {
        const serialNumber = device.getSerial();
        this.clients.clients
          .filter(
            (cl) =>
              cl.sendTalkbackStream[serialNumber] === true && cl.isConnected,
          )
          .forEach((client) => {
            if (client.schemaVersion >= 13) {
              client.sendEvent({
                source: "device",
                event: DeviceEvent.talkbackStopped,
                serialNumber: serialNumber,
              });
            }
            client.sendTalkbackStream[serialNumber] = false;
            DeviceMessageHandler.removeTalkbackingDevice(
              station.getSerial(),
              client,
            );
          });
      },
    );

    this.clients.driver.on(
      "station image download",
      (station: Station, file: string, image: any) => {
        this.logger.info(
          `Snapshot image downloaded for station ${station.getSerial()}: file=${file} mime=${image?.type?.mime ?? "unknown"} bytes=${image?.data?.length ?? 0}`,
        );
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.imageDownloaded,
            serialNumber: station.getSerial(),
            file: file,
            image: image,
          },
          17,
        );
      },
    );
  }

  private removePendingNotification(
    stationSerial: string,
    notification: PendingNotification,
  ): void {
    const pending = this.pendingNotifications.get(stationSerial);
    if (!pending) {
      return;
    }
    const index = pending.indexOf(notification);
    if (index >= 0) {
      pending.splice(index, 1);
    }
    if (notification.timeout) {
      clearTimeout(notification.timeout);
    }
    if (pending.length === 0) {
      this.pendingNotifications.delete(stationSerial);
    }
  }

  private sendPendingDeviceNotifications(
    stationSerial: string,
    device: Device,
    image?: Picture,
  ): void {
    const pending = this.pendingNotifications
      .get(stationSerial)
      ?.filter(
        (notification) =>
          notification.device.getSerial() === device.getSerial(),
      );
    for (const notification of pending ?? []) {
      this.sendNotificationEmail(
        notification.id,
        notification.eventType,
        notification.device,
        notification.extra,
        image,
        notification,
      );
      this.removePendingNotification(stationSerial, notification);
    }
  }

  private forwardEvent(
    data: OutgoingEvent,
    minSchemaVersion: number,
    maxSchemaVersion: number = internalSchemaVersion,
  ): void {
    // Forward event to all connected clients
    this.clients.clients.forEach((client) => {
      if (
        client.schemaVersion >= minSchemaVersion &&
        client.schemaVersion <= maxSchemaVersion
      ) {
        this.sendEvent(client, data);
      }
    });
  }

  private sendEvent(client: Client, data: OutgoingEvent): void {
    // Send event to connected client only
    if (client.receiveEvents && client.isConnected) {
      client.sendEvent(data);
    }
  }

  private setupStation(station: Station): void {
    station.on("connect", () => {
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.connected,
          serialNumber: station.getSerial(),
        },
        0,
      );
    });

    station.on("close", () => {
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.disconnected,
          serialNumber: station.getSerial(),
        },
        0,
      );
    });

    station.on("connection error", () => {
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.connectionError,
          serialNumber: station.getSerial(),
        },
        13,
      );
    });

    station.on("guard mode", (station: Station, guardMode: number) => {
      // Event for schemaVersion <= 2
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.guardModeChanged,
          serialNumber: station.getSerial(),
          guardMode: guardMode,
          currentMode: station.getCurrentMode() as number,
        },
        0,
        2,
      );
      // Event for schemaVersion >= 3
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.guardModeChanged,
          serialNumber: station.getSerial(),
          guardMode: guardMode,
        },
        3,
      );
    });

    station.on("current mode", (station: Station, currentMode: number) => {
      // Event for schemaVersion <= 2
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.guardModeChanged,
          serialNumber: station.getSerial(),
          guardMode: station.getGuardMode() as number,
          currentMode: currentMode,
        },
        0,
        2,
      );
      //Event for schemaVersion >= 3
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.currentModeChanged,
          serialNumber: station.getSerial(),
          currentMode: currentMode,
        },
        3,
      );
    });

    station.on("alarm event", (station: Station, alarmEvent: AlarmEvent) => {
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.alarmEvent,
          serialNumber: station.getSerial(),
          alarmEvent: alarmEvent,
        },
        3,
      );
    });

    station.on(
      "rtsp url",
      (station: Station, channel: number, value: string) => {
        this.clients.driver
          .getStationDevice(station.getSerial(), channel)
          .then((device: Device) => {
            this.forwardEvent(
              {
                source: "device",
                event: DeviceEvent.gotRtspUrl,
                serialNumber: device.getSerial(),
                rtspUrl: value,
              },
              0,
            );
          })
          .catch();
      },
    );

    station.on("command result", (station: Station, result: CommandResult) => {
      if (
        result.channel === Station.CHANNEL ||
        result.channel === Station.CHANNEL_INDOOR
      ) {
        //Station command result
        let command: string | undefined = undefined;
        switch (result.command_type) {
          case CommandType.CMD_HUB_REBOOT:
            command = StationCommand.reboot;
            break;
          case CommandType.CMD_SET_ARMING:
            command = StationCommand.setGuardMode;
            break;
          case CommandType.CMD_SET_TONE_FILE:
            command = StationCommand.triggerAlarm;
            break;
        }
        if (command !== undefined) {
          this.forwardEvent(
            {
              source: "station",
              event: StationEvent.commandResult,
              serialNumber: station.getSerial(),
              command: command.split(".")[1],
              returnCode: result.return_code,
              returnCodeName:
                ErrorCode[result.return_code] !== undefined
                  ? ErrorCode[result.return_code]
                  : "UNKNOWN",
            },
            0,
            12,
          );
        }
        if (result.customData !== undefined) {
          if (result.customData.property !== undefined) {
            this.forwardEvent(
              {
                source: "station",
                event: StationEvent.commandResult,
                serialNumber: station.getSerial(),
                command: "set_property",
                returnCode: result.return_code,
                returnCodeName:
                  ErrorCode[result.return_code] !== undefined
                    ? ErrorCode[result.return_code]
                    : "UNKNOWN",
                customData: result.customData,
              },
              13,
            );
          } else if (
            result.customData.command !== undefined &&
            result.customData.command.name.startsWith("station")
          ) {
            const command = result.customData.command.name;
            this.forwardEvent(
              {
                source: "station",
                event: StationEvent.commandResult,
                serialNumber: station.getSerial(),
                command: convertCamelCaseToSnakeCase(
                  command.replace("station", ""),
                ),
                returnCode: result.return_code,
                returnCodeName:
                  ErrorCode[result.return_code] !== undefined
                    ? ErrorCode[result.return_code]
                    : "UNKNOWN",
                customData: result.customData,
              },
              13,
            );
          }
        }
      } else {
        // Device command result
        let command: string | undefined = undefined;
        switch (result.command_type as number) {
          case CommandType.CMD_DEVS_SWITCH:
            command = DeviceCommand.enableDevice;
            break;
          case CommandType.CMD_DOORLOCK_DATA_PASS_THROUGH:
            command = DeviceCommand.lockDevice;
            break;
          case CommandType.CMD_EAS_SWITCH:
            command = DeviceCommand.setAntiTheftDetection;
            break;
          case CommandType.CMD_IRCUT_SWITCH:
            command = DeviceCommand.setAutoNightVision;
            break;
          case CommandType.CMD_PIR_SWITCH:
          case CommandType.CMD_INDOOR_DET_SET_MOTION_DETECT_ENABLE:
          case ParamType.COMMAND_MOTION_DETECTION_PACKAGE:
            command = DeviceCommand.setMotionDetection;
            break;
          case CommandType.CMD_INDOOR_DET_SET_PET_ENABLE:
            command = DeviceCommand.setPetDetection;
            break;
          case CommandType.CMD_NAS_SWITCH:
            command = DeviceCommand.setRTSPStream;
            break;
          case CommandType.CMD_INDOOR_DET_SET_SOUND_DETECT_ENABLE:
            command = DeviceCommand.setSoundDetection;
            break;
          case CommandType.CMD_DEV_LED_SWITCH:
          case CommandType.CMD_INDOOR_LED_SWITCH:
          case CommandType.CMD_BAT_DOORBELL_SET_LED_ENABLE:
          case ParamType.COMMAND_LED_NIGHT_OPEN:
            command = DeviceCommand.setStatusLed;
            break;
          case CommandType.CMD_SET_DEVS_OSD:
            command = DeviceCommand.setWatermark;
            break;
          case CommandType.CMD_INDOOR_ROTATE:
            command = DeviceCommand.panAndTilt;
            break;
          case CommandType.CMD_INDOOR_PAN_CALIBRATION:
            command = DeviceCommand.calibrate;
            break;
          case CommandType.CMD_SET_DEVS_TONE_FILE:
            command = DeviceCommand.triggerAlarm;
            break;
          case CommandType.CMD_DOWNLOAD_VIDEO:
            command = DeviceCommand.startDownload;
            break;
          case CommandType.CMD_DOWNLOAD_CANCEL:
            command = DeviceCommand.cancelDownload;
            break;
          case CommandType.CMD_START_REALTIME_MEDIA:
          case ParamType.COMMAND_START_LIVESTREAM:
            command = DeviceCommand.startLivestream;
            break;
          case CommandType.CMD_STOP_REALTIME_MEDIA:
            command = DeviceCommand.stopLivestream;
            break;
          case CommandType.CMD_BAT_DOORBELL_QUICK_RESPONSE:
            //case 1004: //TODO: CMD_STOP_REALTIME_MEDIA has the same number
            command = DeviceCommand.quickResponse;
            break;
        }
        if (command !== undefined) {
          this.clients.driver
            .getStationDevice(station.getSerial(), result.channel)
            .then((device: Device) => {
              this.forwardEvent(
                {
                  source: "device",
                  event: DeviceEvent.commandResult,
                  serialNumber: device.getSerial(),

                  command: command!.split(".")[1],
                  returnCode: result.return_code,
                  returnCodeName:
                    ErrorCode[result.return_code] !== undefined
                      ? ErrorCode[result.return_code]
                      : "UNKNOWN",
                },
                0,
                12,
              );
            })
            .catch();
        }
        if (result.customData !== undefined) {
          if (result.customData.property !== undefined) {
            this.clients.driver
              .getStationDevice(station.getSerial(), result.channel)
              .then((device: Device) => {
                this.forwardEvent(
                  {
                    source: "device",
                    event: DeviceEvent.commandResult,
                    serialNumber: device.getSerial(),
                    command: "set_property",
                    returnCode: result.return_code,
                    returnCodeName:
                      ErrorCode[result.return_code] !== undefined
                        ? ErrorCode[result.return_code]
                        : "UNKNOWN",
                    customData: result.customData,
                  },
                  13,
                );
              })
              .catch();
          } else if (
            result.customData.command !== undefined &&
            result.customData.command.name.startsWith("device")
          ) {
            const command = result.customData.command.name;
            this.clients.driver
              .getStationDevice(station.getSerial(), result.channel)
              .then((device: Device) => {
                this.forwardEvent(
                  {
                    source: "device",
                    event: DeviceEvent.commandResult,
                    serialNumber: device.getSerial(),
                    command: convertCamelCaseToSnakeCase(
                      command.replace("device", ""),
                    ),
                    returnCode: result.return_code,
                    returnCodeName:
                      ErrorCode[result.return_code] !== undefined
                        ? ErrorCode[result.return_code]
                        : "UNKNOWN",
                    customData: result.customData,
                  },
                  13,
                );
              })
              .catch();
          }
        }
      }
    });

    station.on(
      "property changed",
      (
        station: Station,
        name: string,
        value: PropertyValue,
        ready: boolean,
      ) => {
        if (ready && !name.startsWith("hidden-")) {
          this.forwardEvent(
            {
              source: "station",
              event: StationEvent.propertyChanged,
              serialNumber: station.getSerial(),
              name: name,
              value: value as JSONValue,
              timestamp: +new Date(),
            },
            0,
            9,
          );
          this.forwardEvent(
            {
              source: "station",
              event: StationEvent.propertyChanged,
              serialNumber: station.getSerial(),
              name: name,
              value: value as JSONValue,
            },
            10,
          );
        }
      },
    );

    station.on(
      "alarm delay event",
      (station: Station, alarmDelayEvent: AlarmEvent, alarmDelay: number) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.alarmDelayEvent,
            serialNumber: station.getSerial(),
            alarmDelayEvent: alarmDelayEvent,
            alarmDelay: alarmDelay,
          },
          11,
        );
      },
    );

    station.on("alarm armed event", (station: Station) => {
      this.forwardEvent(
        {
          source: "station",
          event: StationEvent.alarmArmedEvent,
          serialNumber: station.getSerial(),
        },
        11,
      );
    });

    station.on(
      "alarm arm delay event",
      (station: Station, armDelay: number) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.alarmArmDelayEvent,
            serialNumber: station.getSerial(),
            armDelay: armDelay,
          },
          12,
        );
      },
    );

    station.on(
      "device pin verified",
      (deviceSN: string, successfull: boolean) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.pinVerified,
            serialNumber: deviceSN,
            successfull: successfull,
          },
          13,
        );
      },
    );

    station.on(
      "database query latest",
      (
        station: Station,
        returnCode: DatabaseReturnCode,
        data: Array<DatabaseQueryLatestInfo>,
      ) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.databaseQueryLatest,
            serialNumber: station.getSerial(),
            returnCode: returnCode,
            data: data,
          },
          18,
        );
      },
    );

    station.on(
      "database query local",
      (
        station: Station,
        returnCode: DatabaseReturnCode,
        data: Array<DatabaseQueryLocal>,
      ) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.databaseQueryLocal,
            serialNumber: station.getSerial(),
            returnCode: returnCode,
            data: data,
          },
          18,
        );
      },
    );

    station.on(
      "database count by date",
      (
        station: Station,
        returnCode: DatabaseReturnCode,
        data: Array<DatabaseCountByDate>,
      ) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.databaseCountByDate,
            serialNumber: station.getSerial(),
            returnCode: returnCode,
            data: data,
          },
          18,
        );
      },
    );

    station.on(
      "database delete",
      (
        station: Station,
        returnCode: DatabaseReturnCode,
        failedIds: Array<unknown>,
      ) => {
        this.forwardEvent(
          {
            source: "station",
            event: StationEvent.databaseDelete,
            serialNumber: station.getSerial(),
            returnCode: returnCode,
            failedIds: failedIds,
          },
          18,
        );
      },
    );
  }

  private async queueSnapshotNotification(
    eventType: string,
    device: Device,
    extra?: any,
  ): Promise<void> {
    const station = await this.clients.driver.getStation(
      device.getStationSerial(),
    );
    const serial = station.getSerial();
    if (!this.pendingNotifications.has(serial)) {
      this.pendingNotifications.set(serial, []);
    }
    const notification: PendingNotification = {
      id: randomUUID(),
      eventType,
      device,
      extra,
      queuedAt: Date.now(),
    };
    notification.timeout = setTimeout(() => {
      const pending = this.pendingNotifications.get(serial);
      if (pending?.includes(notification)) {
        this.logger.error(
          `Snapshot not available for ${eventType} on ${device.getName()} (${device.getSerial()}); sending email without attachment`,
        );
        void this.sendNotificationEmail(
          notification.id,
          eventType,
          device,
          extra,
          undefined,
          notification,
        );
        this.removePendingNotification(serial, notification);
      }
    }, 60_000);
    this.pendingNotifications.get(serial)!.push(notification);
    this.logger.info(
      `Queued ${eventType} email notification notification_id=${notification.id} for ${device.getName()} (${device.getSerial()})`,
    );
    const pictureUrl = device.getPropertyValue(PropertyName.DevicePictureUrl);
    if (
      typeof pictureUrl === "string" &&
      pictureUrl.length > 0 &&
      !/^https?:\/\//i.test(pictureUrl) &&
      typeof station.downloadImage === "function"
    ) {
      const snapshotTimeMs = this.parseSnapshotTimeMs(pictureUrl);
      const snapshotAgeMs =
        snapshotTimeMs !== undefined
          ? notification.queuedAt - snapshotTimeMs
          : undefined;
      if (
        snapshotAgeMs !== undefined &&
        snapshotAgeMs > this.snapshotMaxAgeMs
      ) {
        // A frozen picture pointer would re-attach an image from a past event;
        // wait for a fresh property update instead (the 60s timeout sends
        // without attachment if none arrives) and try to un-stick the pointer.
        this.logger.warn(
          `Stale snapshot path for ${eventType} on ${device.getName()} (${device.getSerial()}): ` +
            `${pictureUrl} is ${Math.round(snapshotAgeMs / 1000)}s older than the event; ` +
            `not attaching it`,
        );
        this.requestCloudRefresh(
          `stale device picture path for ${device.getSerial()}`,
        );
        return;
      }
      try {
        station.downloadImage(pictureUrl);
        notification.snapshotPath = pictureUrl;
        notification.snapshotTimeMs = snapshotTimeMs;
        this.logger.info(
          `Requested station snapshot for ${eventType} on ${device.getName()} (${device.getSerial()}) using current device picture path`,
        );
      } catch (error) {
        this.logger.error(
          `Unable to request station snapshot for ${eventType} on ${device.getName()} (${device.getSerial()})`,
          error,
        );
      }
    } else {
      this.logger.info(
        `Waiting for snapshot image update for ${eventType} on ${device.getName()} (${device.getSerial()})`,
      );
    }
  }

  private setupDevice(device: Device): void {
    device.on(
      "property changed",
      (device: Device, name: string, value: PropertyValue) => {
        if (name === PropertyName.DevicePicture && value) {
          this.sendPendingDeviceNotifications(
            device.getStationSerial(),
            device,
            value as Picture,
          );
        }
      },
    );

    device.on("motion detected", async (device: Device, state: boolean) => {
      if (state) {
        await this.queueSnapshotNotification("Motion Detected", device);
      }
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.motionDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on(
      "person detected",
      async (device: Device, state: boolean, person: string) => {
        if (state) {
          await this.queueSnapshotNotification("Person Detected", device, {
            person,
          });
        }
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.personDetected,
            serialNumber: device.getSerial(),
            state: state,
            person: person,
          },
          0,
        );
      },
    );

    device.on("crying detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.cryingDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on("pet detected", async (device: Device, state: boolean) => {
      if (state) {
        await this.queueSnapshotNotification("Pet Detected", device);
      }
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.petDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on("vehicle detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.vehicleDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        14,
      );
    });

    device.on("sound detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.soundDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on("rings", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.rings,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on("package delivered", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.packageDelivered,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("package stranded", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.packageStranded,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("package taken", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.packageTaken,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("someone loitering", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.someoneLoitering,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("radar motion detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.radarMotionDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("open", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.sensorOpen,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on(
      "911 alarm",
      (device: Device, state: boolean, detail: SmartSafeAlarm911Event) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.alarm911,
            serialNumber: device.getSerial(),
            state: state,
            detail: detail,
          },
          13,
        );
      },
    );

    device.on(
      "shake alarm",
      (device: Device, state: boolean, detail: SmartSafeShakeAlarmEvent) => {
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.shakeAlarm,
            serialNumber: device.getSerial(),
            state: state,
            detail: detail,
          },
          13,
        );
      },
    );

    device.on("wrong try-protect alarm", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.wrongTryProtectAlarm,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("long time not close", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.LongTimeNotClose,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("jammed", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.jammed,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("low battery", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.lowBattery,
          serialNumber: device.getSerial(),
          state: state,
        },
        13,
      );
    });

    device.on("locked", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.locked,
          serialNumber: device.getSerial(),
          state: state,
        },
        0,
      );
    });

    device.on(
      "stranger person detected",
      async (device: Device, state: boolean) => {
        if (state) {
          await this.queueSnapshotNotification(
            "Stranger Person Detected",
            device,
          );
        }
        this.forwardEvent(
          {
            source: "device",
            event: DeviceEvent.strangerPersonDetected,
            serialNumber: device.getSerial(),
            state: state,
          },
          15,
        );
      },
    );

    device.on("dog detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.dogDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        15,
      );
    });

    device.on("dog lick detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.dogLickDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        15,
      );
    });

    device.on("dog poop detected", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.dogPoopDetected,
          serialNumber: device.getSerial(),
          state: state,
        },
        15,
      );
    });

    device.on(
      "property changed",
      (device: Device, name: string, value: PropertyValue, ready: boolean) => {
        if (ready && !name.startsWith("hidden-")) {
          this.forwardEvent(
            {
              source: "device",
              event: DeviceEvent.propertyChanged,
              serialNumber: device.getSerial(),
              name: name,
              value: value as JSONValue,
              timestamp: +new Date(),
            },
            0,
            9,
          );
          this.forwardEvent(
            {
              source: "device",
              event: DeviceEvent.propertyChanged,
              serialNumber: device.getSerial(),
              name: name,
              value: value as JSONValue,
            },
            10,
          );
        }
      },
    );

    device.on("open", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.open,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("tampering", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.tampering,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("low temperature", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.lowTemperature,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("high temperature", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.highTemperature,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("pin incorrect", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.pinIncorrect,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("lid stuck", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.lidStuck,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });

    device.on("battery fully charged", (device: Device, state: boolean) => {
      this.forwardEvent(
        {
          source: "device",
          event: DeviceEvent.batteryFullyCharged,
          serialNumber: device.getSerial(),
          state: state,
        },
        21,
      );
    });
  }

  private async sendNotificationEmail(
    notificationId: string,
    eventType: string,
    device: Device,
    extra?: any,
    image?: Picture,
    notification?: PendingNotification,
  ): Promise<void> {
    const eventTimeMs = notification?.queuedAt ?? Date.now();
    const headers: Record<string, string> = {
      "X-Eufy-Event-Time": new Date(eventTimeMs).toISOString(),
      "X-Eufy-Notification-ID": notificationId,
    };
    const mailOptions: any = {
      from: this.options.senderEmail,
      to: this.options.recipientEmail,
      subject: `[Eufy] ${eventType} on device ${device.getName()}`,
      text: `Event: ${eventType}\nDevice: ${device.getName()} (${device.getSerial()})\n${extra ? JSON.stringify(extra) : ""}`,
      headers,
    };
    const attachment = this.buildSnapshotAttachment(eventType, device, image);
    if (attachment) {
      mailOptions.attachments = [attachment];
      if (notification?.snapshotTimeMs !== undefined) {
        headers["X-Eufy-Snapshot-Time"] = new Date(
          notification.snapshotTimeMs,
        ).toISOString();
      }
    }
    try {
      const result = await deliverEmailWithRetry(
        () =>
          nodemailer.createTransport({
            host: this.options.smtpHost,
            port: this.options.smtpPort,
            secure: this.options.smtpPort === 465, // true for 465, false for other ports
            auth: {
              user: this.options.smtpUser || this.options.senderEmail,
              pass: this.options.smtpPassword,
            },
            connectionTimeout: this.options.smtpConnectionTimeoutMs,
            greetingTimeout: this.options.smtpGreetingTimeoutMs,
            socketTimeout: this.options.smtpSocketTimeoutMs,
          }),
        mailOptions,
        {
          maxAttempts: this.options.smtpMaxAttempts,
          retryDelayMs: this.options.smtpRetryDelayMs,
        },
        (error, attempt) => {
          this.logger.warn(
            `Email delivery attempt failed notification_id=${notificationId} attempt=${attempt}/${this.options.smtpMaxAttempts}`,
            error,
          );
        },
      );
      this.logger.info(
        `Email sent successfully notification_id=${notificationId} attempt=${result.attempts}/${this.options.smtpMaxAttempts}: ${result.info.response}`,
      );
    } catch (error) {
      const attempts =
        error instanceof EmailDeliveryError
          ? error.attempts
          : this.options.smtpMaxAttempts;
      this.logger.error(
        `Error sending email notification_id=${notificationId} attempts=${attempts}`,
        error,
      );
    }
  }

  private buildSnapshotAttachment(
    eventType: string,
    device: Device,
    image?: Picture,
  ): any | undefined {
    if (!image?.data?.length) {
      return undefined;
    }

    const content = Buffer.isBuffer(image.data)
      ? image.data
      : Buffer.from(image.data as any, "base64");
    const mime = image.type?.mime || "application/octet-stream";
    const ext =
      image.type?.ext && image.type.ext !== "unknown"
        ? image.type.ext
        : mime.startsWith("image/")
          ? mime.split("/")[1]
          : "bin";

    if (!mime.startsWith("image/")) {
      this.logger.error(
        `Ignoring unsupported snapshot for ${eventType} on ${device.getName()} (${device.getSerial()}): mime=${mime} bytes=${content.length}`,
      );
      return undefined;
    }

    this.logger.info(
      `Attaching snapshot for ${eventType} on ${device.getName()} (${device.getSerial()}): mime=${mime} ext=${ext} bytes=${content.length}`,
    );
    return {
      filename: `snapshot.${ext}`,
      content,
      contentType: mime,
    };
  }
}

import { Request, Response } from "express";
import { fetchNotifications } from "../services/notification.service";
import { Log } from "../middleware/logger";

export async function getNotifications(req: Request, res: Response) {
  try {
    await Log("backend", "info", "controller", "GET /notifications");

    const data = await fetchNotifications(req.query);

    res.status(200).json(data);
  } catch (err) {
    await Log("backend", "error", "controller", "Controller error");

    res.status(500).json({
      message: "Internal Server Error",
    });
  }
}
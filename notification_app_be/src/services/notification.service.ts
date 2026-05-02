import axios from "axios";
import { Log } from "../middleware/logger";

export async function fetchNotifications(query: any) {
  try {
    await Log("backend", "info", "service", "Fetching notifications");

    const res = await axios.get(
      `${process.env.BASE_URL}/notifications`,
      {
        headers: {
          Authorization: `Bearer ${process.env.ACCESS_TOKEN}`,
        },
        params: query,
      }
    );

    await Log("backend", "info", "service", "Fetched notifications");

    return res.data;
  } catch (err) {
    await Log("backend", "error", "service", "Error fetching notifications");
    throw err;
  }
}
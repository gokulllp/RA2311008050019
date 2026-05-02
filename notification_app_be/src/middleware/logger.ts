import axios from "axios";

export async function Log(
  stack: string,
  level: string,
  pkg: string,
  message: string
) {
  try {
    await axios.post(
      `${process.env.BASE_URL}/logs`,
      {
        stack,
        level,
        package: pkg,
        message,
      },
      {
        headers: {
          Authorization: `Bearer ${process.env.ACCESS_TOKEN}`,
          "Content-Type": "application/json",
        },
      }
    );
  } catch (err: any) {
    console.error("Log failed:", err.message);
  }
}
/*
  Warnings:

  - A unique constraint covering the columns `[timestamp,measurement,value,userId,podId,locationId]` on the table `session` will be added. If there are existing duplicate values, this will fail.

*/
-- CreateIndex
CREATE UNIQUE INDEX "session_timestamp_measurement_value_userId_podId_locationId_key" ON "session"("timestamp", "measurement", "value", "userId", "podId", "locationId");

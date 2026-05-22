/*
  Warnings:

  - A unique constraint covering the columns `[name]` on the table `location` will be added. If there are existing duplicate values, this will fail.
  - A unique constraint covering the columns `[timestamp,measurement,value,userId,podId,locationId]` on the table `songs` will be added. If there are existing duplicate values, this will fail.
  - A unique constraint covering the columns `[name,podId]` on the table `user` will be added. If there are existing duplicate values, this will fail.
  - A unique constraint covering the columns `[timestamp,measurement,field,value,userId,podId,locationId]` on the table `user_disclaimer` will be added. If there are existing duplicate values, this will fail.
  - A unique constraint covering the columns `[timestamp,measurement,field,value,userId,podId,locationId]` on the table `user_rating` will be added. If there are existing duplicate values, this will fail.

*/
-- CreateIndex
CREATE UNIQUE INDEX "location_name_key" ON "location"("name");

-- CreateIndex
CREATE UNIQUE INDEX "songs_timestamp_measurement_value_userId_podId_locationId_key" ON "songs"("timestamp", "measurement", "value", "userId", "podId", "locationId");

-- CreateIndex
CREATE UNIQUE INDEX "user_name_podId_key" ON "user"("name", "podId");

-- CreateIndex
CREATE UNIQUE INDEX "user_disclaimer_timestamp_measurement_field_value_userId_po_key" ON "user_disclaimer"("timestamp", "measurement", "field", "value", "userId", "podId", "locationId");

-- CreateIndex
CREATE UNIQUE INDEX "user_rating_timestamp_measurement_field_value_userId_podId__key" ON "user_rating"("timestamp", "measurement", "field", "value", "userId", "podId", "locationId");

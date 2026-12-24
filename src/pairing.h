// Whether the files found for the channels belong together: findInputFiles's and setup's warnings, by the names alone.
#ifndef PIW_PAIRING_H
#define PIW_PAIRING_H

#include <string>
#include <vector>

namespace piw {
namespace detail {

// aFiles[channel][timepoint]: paths, each channel in name order and with as many files as the others; aPatterns: one a
// channel, which every name of the channel contains. No file is opened. May throw std::bad_alloc.
//
// The channels' files are the time points 0, 1, 2, ... in name order, so a time point that is missing in one channel, and
// another one in the other, leaves equal counts and pairs images of different times. What a name says of its time point is
// the name without the channel's pattern, the numbers that are the same in the whole channel (a wavelength, a camera) and
// those that are times (30000msec, 969msecAbs, 15h30, 20260102, and 1530 or 15-30-12 after a date): two channels' times differ
// for good reasons. Where that does not tell a channel's files apart, their folders count too, and then the times.
//
// It only warns: names cannot prove a fault. Two cameras that count their own images, one of them with one more, and two
// channels half a step apart with times in whole seconds have the same names as channels with missing files.
// A warning where files have a file of the same name, in this sense, at another time point of the other channel. But none
// where all are off by the same number of time points and only times tell the files apart, or fewer than half have such a file.
// A warning also where the names differ in more, but a number that counts through both channels differs at a time
// point, while at least half of its values are in both channels; and where a channel's name order is not its numbers' order
// (t1, t10, t2).
// aWarnings gets the warnings as sentences, at most one of each of the two kinds: of the channels the plainest case (more than
// half of the files have a counterpart, some at another time point), else the first.
void checkPairing(const std::vector<std::string>& aPatterns, const std::vector<std::vector<std::string> >& aFiles,
                  std::vector<std::string>& aWarnings);

}  // namespace detail
}  // namespace piw

#endif

"""Independent base-coordinate model for the deterministic zero-bin fixture."""

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Piece:
    source: str
    left: int
    right: int
    forward: bool = True
    visible: bool = True

    @property
    def length(self):
        return self.right - self.left

    def reversed(self):
        return replace(self, forward=not self.forward)

    def split(self, offset):
        assert 0 < offset < self.length
        if self.forward:
            point = self.left + offset
            return replace(self, right=point), replace(self, left=point)
        point = self.right - offset
        return replace(self, left=point), replace(self, right=point)


class Axis:
    def __init__(self, pieces):
        self.pieces = list(pieces)

    def copy(self):
        return Axis(self.pieces)

    def begins(self, index):
        return sum(piece.length for piece in self.pieces[:index])

    def bounds(self, first, stop):
        return dict(startBP=self.begins(first), endBP=self.begins(stop))

    def reverse(self, first, stop):
        self.pieces[first:stop] = [piece.reversed() for piece in self.pieces[first:stop][::-1]]

    def move(self, first, stop, destination):
        moved = self.pieces[first:stop]
        del self.pieces[first:stop]
        if destination > first:
            destination -= len(moved)
        self.pieces[destination:destination] = moved

    def split(self, index, offset):
        self.pieces[index:index + 1] = self.pieces[index].split(offset)

    def project(self, source, left, right, compact=False):
        position = 0
        result = []
        for piece in self.pieces:
            if compact and not piece.visible:
                continue
            if piece.source == source:
                a, b = max(piece.left, left), min(piece.right, right)
                if b > a:
                    shift = (a - piece.left, b - piece.left) if piece.forward else (piece.right - b, piece.right - a)
                    result.append((position + shift[0], position + shift[1]))
            position += piece.length
        return result

    def positions(self):
        assembly = visible = 0
        for piece in self.pieces:
            yield piece, assembly, visible if piece.visible else None
            assembly += piece.length
            if piece.visible:
                visible += piece.length

    def sequence(self, sequences, compact=False):
        complement = str.maketrans("ACGT", "TGCA")
        parts = []
        for piece in self.pieces:
            if piece.visible or not compact:
                bases = sequences[piece.source][piece.left:piece.right]
                parts.append(bases if piece.forward else bases.translate(complement)[::-1])
        return "".join(parts)
